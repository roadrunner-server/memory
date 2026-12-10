package memoryjobs

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"testing"
	"time"

	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type fakeQueue struct {
	items chan jobs.Job
}

func (q *fakeQueue) Insert(item jobs.Job) { q.items <- item }
func (*fakeQueue) Remove(string) []jobs.Job {
	return nil
}
func (q *fakeQueue) ExtractMin() jobs.Job { return <-q.items }
func (q *fakeQueue) Len() uint64          { return uint64(len(q.items)) }

type testPipeline struct {
	name     string
	driver   string
	priority int64
}

func (p *testPipeline) Name() string                      { return p.name }
func (p *testPipeline) Driver() string                    { return p.driver }
func (p *testPipeline) Priority() int64                   { return p.priority }
func (*testPipeline) With(string, any)                    {}
func (*testPipeline) Has(string) bool                     { return false }
func (*testPipeline) String(_ string, d string) string    { return d }
func (*testPipeline) Int(_ string, d int) int             { return d }
func (*testPipeline) Bool(_ string, d bool) bool          { return d }
func (*testPipeline) Map(string, map[string]string) error { return nil }
func (*testPipeline) Get(string) any                      { return nil }

var _ jobs.Pipeline = (*testPipeline)(nil)

type testMessage struct {
	name     string
	id       string
	payload  []byte
	headers  map[string][]string
	priority int64
	groupID  string
}

func (m *testMessage) ID() string                   { return m.id }
func (m *testMessage) GroupID() string              { return m.groupID }
func (m *testMessage) Priority() int64              { return m.priority }
func (m *testMessage) Name() string                 { return m.name }
func (m *testMessage) Payload() []byte              { return m.payload }
func (*testMessage) Delay() int64                   { return 0 }
func (*testMessage) AutoAck() bool                  { return false }
func (m *testMessage) Headers() map[string][]string { return m.headers }
func (m *testMessage) UpdatePriority(p int64)       { m.priority = p }
func (*testMessage) Offset() int64                  { return 0 }
func (*testMessage) Partition() int32               { return 0 }
func (*testMessage) Topic() string                  { return "" }
func (*testMessage) Metadata() string               { return "" }

var _ jobs.Message = (*testMessage)(nil)

func TestTracePropagationPushAndConsumeActiveOTEL(t *testing.T) {
	const (
		incomingTraceID = "120f8a404939b97f421a85987290fcd2"
		producerSpanID  = "54c68ba15d8bc32d"
	)

	tests := []struct {
		name             string
		inputHeaders     map[string][]string
		extraWantHeaders map[string][]string
		hasParentTrace   bool
		skipCallerSpan   bool
	}{
		{
			name: "lowercase traceparent, tracestate, and baggage",
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"tracestate":  {"vendor=value"},
				"baggage":     {"user=alice"},
				"x-custom":    {"keep"},
			},
			extraWantHeaders: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
				"x-custom":   {"keep"},
			},
			hasParentTrace: true,
		},
		{
			name: "canonical Traceparent",
			inputHeaders: map[string][]string{
				"Traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
			},
			hasParentTrace: true,
		},
		{
			name:         "nil headers on Push",
			inputHeaders: nil,
		},
		{
			name:           "Push without caller span uses driver tracer",
			inputHeaders:   nil,
			skipCallerSpan: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			q := &fakeQueue{items: make(chan jobs.Job, 4)}
			pipe := &testPipeline{name: "mail", driver: pluginName, priority: 10}
			log := slog.New(slog.NewTextHandler(io.Discard, nil))

			drv, err := FromPipeline(tp, pipe, log, q)
			require.NoError(t, err)
			require.NoError(t, drv.Run(t.Context(), pipe))

			pushCtx := t.Context()
			if tc.hasParentTrace {
				pushCtx = drv.prop.Extract(pushCtx, headerCarrier(tc.inputHeaders))
			}
			if !tc.skipCallerSpan {
				ctx, sp := tp.Tracer("jobs").Start(pushCtx, "push")
				sp.End()
				pushCtx = ctx
			}

			msgJob := &testMessage{
				id:       "job-1",
				name:     "mail.login",
				groupID:  "mail",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  maps.Clone(tc.inputHeaders),
				priority: 1,
			}
			require.NoError(t, drv.Push(pushCtx, msgJob))

			var item jobs.Job
			select {
			case item = <-q.items:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for listener item")
			}

			// Pause stops the consumer goroutine after span.End() before Stop clears localQueue.
			require.NoError(t, drv.Pause(t.Context(), pipe.Name()))
			require.NoError(t, drv.Stop(t.Context()))

			var pushSpan, memPushSpan, memListenerSpan tracetest.SpanStub
			for _, s := range exp.GetSpans() {
				switch s.Name {
				case "push":
					pushSpan = s
				case "in_memory_push":
					memPushSpan = s
				case "in_memory_listener":
					memListenerSpan = s
				}
			}

			require.Equal(t, "in_memory_push", memPushSpan.Name)
			if !tc.skipCallerSpan {
				require.Equal(t, pushSpan.SpanContext.TraceID(), memPushSpan.SpanContext.TraceID())
				require.Equal(t, pushSpan.SpanContext.SpanID(), memPushSpan.Parent.SpanID())
			} else {
				require.False(t, memPushSpan.Parent.IsValid())
			}
			if tc.hasParentTrace {
				require.Equal(t, incomingTraceID, memPushSpan.SpanContext.TraceID().String())
			}

			require.Equal(t, "in_memory_listener", memListenerSpan.Name)
			require.Equal(t, memPushSpan.SpanContext.TraceID(), memListenerSpan.SpanContext.TraceID())
			require.Equal(t, memPushSpan.SpanContext.SpanID(), memListenerSpan.Parent.SpanID())

			expectedConsumed := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", memListenerSpan.SpanContext.TraceID().String(), memListenerSpan.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", memListenerSpan.SpanContext.TraceID().String(), memListenerSpan.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expectedConsumed, tc.extraWantHeaders)
			require.Equal(t, expectedConsumed, item.Headers())

			ctxJSON, err := item.Context()
			require.NoError(t, err)

			var parsed struct {
				Headers map[string][]string `json:"headers"`
			}
			require.NoError(t, json.Unmarshal(ctxJSON, &parsed))
			require.Equal(t, expectedConsumed, parsed.Headers)
		})
	}
}

type memoryTestCfg struct{}

func (*memoryTestCfg) UnmarshalKey(_ string, out any) error {
	*out.(**Config) = &Config{}
	return nil
}

func (*memoryTestCfg) Has(string) bool { return true }

func TestTracePropagationNonRecordingOTEL(t *testing.T) {
	const (
		incomingTraceID = "120f8a404939b97f421a85987290fcd2"
		producerSpanID  = "54c68ba15d8bc32d"
	)

	neverExp := tracetest.NewInMemoryExporter()
	neverTP := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.NeverSample()),
		sdktrace.WithSyncer(neverExp),
	)
	t.Cleanup(func() { _ = neverTP.Shutdown(context.Background()) })

	tests := []struct {
		name           string
		tracer         *sdktrace.TracerProvider
		useFromConfig  bool
		inputHeaders   map[string][]string
		hasParentTrace bool
		wantHeaders    map[string][]string
	}{
		{
			name:   "nil tracer via FromPipeline falls back to noop and preserves lowercase traceparent",
			tracer: nil,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			hasParentTrace: true,
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
		},
		{
			name:          "nil tracer via FromConfig falls back to noop and preserves lowercase traceparent",
			tracer:        nil,
			useFromConfig: true,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			hasParentTrace: true,
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
		},
		{
			name:         "nil tracer adds no trace headers to nil headers",
			tracer:       nil,
			inputHeaders: nil,
			wantHeaders:  nil,
		},
		{
			name:   "never-sampled SDK tracer preserves lowercase traceparent without injecting unrecorded span",
			tracer: neverTP,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			hasParentTrace: true,
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			q := &fakeQueue{items: make(chan jobs.Job, 4)}
			pipe := &testPipeline{name: "mail", driver: pluginName, priority: 10}
			log := slog.New(slog.NewTextHandler(io.Discard, nil))

			var (
				drv *Driver
				err error
			)
			if tc.useFromConfig {
				drv, err = FromConfig(tc.tracer, "memory", log, &memoryTestCfg{}, pipe, q)
			} else {
				drv, err = FromPipeline(tc.tracer, pipe, log, q)
			}
			require.NoError(t, err)
			require.NoError(t, drv.Run(t.Context(), pipe))

			parentCtx := t.Context()
			if tc.hasParentTrace {
				parentCtx = drv.prop.Extract(parentCtx, headerCarrier(tc.inputHeaders))
			}

			msgJob := &testMessage{
				id:       "job-1",
				name:     "mail.login",
				groupID:  "mail",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  maps.Clone(tc.inputHeaders),
				priority: 1,
			}
			require.NoError(t, drv.Push(parentCtx, msgJob))

			var item jobs.Job
			select {
			case item = <-q.items:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for listener item")
			}

			require.NoError(t, drv.Pause(t.Context(), pipe.Name()))
			require.NoError(t, drv.Stop(t.Context()))

			require.Equal(t, tc.wantHeaders, item.Headers())
		})
	}

	require.Empty(t, neverExp.GetSpans())
}

func TestTracePropagationDirectItemActiveOTEL(t *testing.T) {
	const (
		traceID             = "120f8a404939b97f421a85987290fcd2"
		staleProducerSpanID = "54c68ba15d8bc32d"
		externalSpanID      = "ad7acdb5412c20d6"
	)

	tests := []struct {
		name             string
		headers          map[string][]string
		wantParentSpanID string
		extraWant        map[string][]string
	}{
		{
			name: "external lowercase traceparent with tracestate and baggage",
			headers: map[string][]string{
				"traceparent": {"00-" + traceID + "-" + externalSpanID + "-01"},
				"tracestate":  {"vendor=value"},
				"baggage":     {"user=alice"},
			},
			wantParentSpanID: externalSpanID,
			extraWant: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
			},
		},
		{
			name: "canonical Traceparent",
			headers: map[string][]string{
				"Traceparent": {"00-" + traceID + "-" + externalSpanID + "-01"},
			},
			wantParentSpanID: externalSpanID,
		},
		{
			name: "rolling upgrade message with stale lowercase and newer canonical Traceparent",
			headers: map[string][]string{
				"traceparent": {"00-" + traceID + "-" + staleProducerSpanID + "-01"},
				"Traceparent": {"00-" + traceID + "-" + externalSpanID + "-01"},
			},
			wantParentSpanID: externalSpanID,
		},
		{
			name:    "nil item headers start root span without panicking",
			headers: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			q := &fakeQueue{items: make(chan jobs.Job, 4)}
			pipe := &testPipeline{name: "mail", driver: pluginName, priority: 10}
			log := slog.New(slog.NewTextHandler(io.Discard, nil))

			drv, err := FromPipeline(tp, pipe, log, q)
			require.NoError(t, err)
			require.NoError(t, drv.Run(t.Context(), pipe))

			drv.localQueue <- &Item{
				Job:     "mail.login",
				Ident:   "job-1",
				Payload: []byte(`{"ok":true}`),
				headers: maps.Clone(tc.headers),
				Options: &Options{Priority: 1, Pipeline: "mail"},
			}

			var item jobs.Job
			select {
			case item = <-q.items:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for listener item")
			}

			require.NoError(t, drv.Pause(t.Context(), pipe.Name()))
			require.NoError(t, drv.Stop(t.Context()))

			spans := exp.GetSpans()
			require.Len(t, spans, 1)
			sp := spans[0]
			require.Equal(t, "in_memory_listener", sp.Name)

			if tc.wantParentSpanID != "" {
				require.Equal(t, traceID, sp.SpanContext.TraceID().String())
				require.Equal(t, tc.wantParentSpanID, sp.Parent.SpanID().String())
			} else {
				require.False(t, sp.Parent.IsValid())
			}

			expected := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", sp.SpanContext.TraceID().String(), sp.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", sp.SpanContext.TraceID().String(), sp.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expected, tc.extraWant)
			require.Equal(t, expected, item.Headers())
		})
	}
}

func TestRequeueNilHeadersAfterNonRecordingConsume(t *testing.T) {
	q := &fakeQueue{items: make(chan jobs.Job, 4)}
	pipe := &testPipeline{name: "mail", driver: pluginName, priority: 10}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	drv, err := FromPipeline(nil, pipe, log, q)
	require.NoError(t, err)
	require.NoError(t, drv.Run(t.Context(), pipe))

	require.NoError(t, drv.Push(t.Context(), &testMessage{
		id:       "job-1",
		name:     "mail.login",
		groupID:  "mail",
		payload:  []byte(`{"email":"a@b.test"}`),
		priority: 1,
	}))

	var item jobs.Job
	select {
	case item = <-q.items:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for listener item")
	}
	require.Nil(t, item.Headers())

	require.NoError(t, item.Requeue(map[string][]string{"attempts": {"1"}}, 0))

	var requeued jobs.Job
	select {
	case requeued = <-q.items:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for requeued item")
	}
	require.Equal(t, map[string][]string{"attempts": {"1"}}, requeued.Headers())

	require.NoError(t, drv.Pause(t.Context(), pipe.Name()))
	require.NoError(t, drv.Stop(t.Context()))
}
