package memory

import (
	"context"
	"log/slog"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/roadrunner-server/memory/v6/memorykv"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type kvTestItem struct {
	key     string
	value   []byte
	timeout string
}

func (i kvTestItem) Key() string     { return i.key }
func (i kvTestItem) Value() []byte   { return i.value }
func (i kvTestItem) Timeout() string { return i.timeout }

func newTestMemoryDriver(t *testing.T) *memorykv.Driver {
	t.Helper()
	d := memorykv.NewInMemoryDriver(slog.New(slog.DiscardHandler), nil)
	t.Cleanup(func() {
		d.Stop(t.Context())
	})
	return d
}

type ttlCase struct {
	name           string
	seed           bool
	seedVal        []byte
	seedTTL        time.Duration
	advanceBefore  time.Duration
	key            string
	op             func(ctx context.Context, d *memorykv.Driver, key, rawTimeout string) error
	timeout        func(now time.Time) string
	wantErr        bool
	wantPresentNow bool
	wantValNow     []byte
	checkTTLNow    bool
	checkBefore    time.Duration
	wantPresentMid bool
	wantValMid     []byte
	checkAfter     time.Duration
	wantPresentEnd bool
	wantValEnd     []byte
}

func runTTLCase(t *testing.T, tc *ttlCase) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		d := newTestMemoryDriver(t)

		if tc.seed {
			seedTimeout := ""
			if tc.seedTTL > 0 {
				seedTimeout = time.Now().UTC().Add(tc.seedTTL).Format(time.RFC3339Nano)
			}
			require.NoError(t, d.Set(ctx, kvTestItem{
				key:     tc.key,
				value:   tc.seedVal,
				timeout: seedTimeout,
			}))
		}

		if tc.advanceBefore > 0 {
			time.Sleep(tc.advanceBefore)
			synctest.Wait()
		}

		rawTimeout := tc.timeout(time.Now())
		err := tc.op(ctx, d, tc.key, rawTimeout)
		if tc.wantErr {
			require.Error(t, err)
			if tc.seed {
				val, getErr := d.Get(ctx, tc.key)
				require.NoError(t, getErr)
				assert.Equal(t, tc.seedVal, val)
			}
			return
		}
		require.NoError(t, err)

		assertEntry(t, d, tc.key, tc.wantPresentNow, tc.wantValNow)
		if tc.checkTTLNow {
			ttls, ttlErr := d.TTL(ctx, tc.key)
			require.NoError(t, ttlErr)
			assert.Equal(t, rawTimeout, ttls[tc.key])
		}

		if tc.checkBefore > 0 {
			time.Sleep(tc.checkBefore)
			synctest.Wait()
			assertEntry(t, d, tc.key, tc.wantPresentMid, tc.wantValMid)
		}

		if tc.checkAfter > 0 {
			time.Sleep(tc.checkAfter)
			synctest.Wait()
			assertEntry(t, d, tc.key, tc.wantPresentEnd, tc.wantValEnd)
		}
	})
}

func assertEntry(t *testing.T, d *memorykv.Driver, key string, wantPresent bool, wantVal []byte) {
	t.Helper()
	ctx := t.Context()

	has, err := d.Has(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, wantPresent, has[key])

	val, err := d.Get(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, wantVal, val)
}

func TestInMemorySetTTL(t *testing.T) {
	t.Parallel()

	setOp := func(val []byte) func(context.Context, *memorykv.Driver, string, string) error {
		return func(ctx context.Context, d *memorykv.Driver, key, rawTimeout string) error {
			return d.Set(ctx, kvTestItem{key: key, value: val, timeout: rawTimeout})
		}
	}

	cases := []ttlCase{
		{
			name:           "1s whole-second RFC3339 with 400ms elapsed expires at deadline",
			advanceBefore:  400 * time.Millisecond,
			key:            "k",
			op:             setOp([]byte("v1")),
			timeout:        func(now time.Time) string { return now.UTC().Add(time.Second).Format(time.RFC3339) },
			wantPresentNow: true,
			wantValNow:     []byte("v1"),
			checkTTLNow:    true,
			checkBefore:    500 * time.Millisecond,
			wantPresentMid: true,
			wantValMid:     []byte("v1"),
			checkAfter:     150 * time.Millisecond,
			wantPresentEnd: false,
		},
		{
			name:           "1s RFC3339Nano arriving 10ms late expires at deadline",
			key:            "k",
			op:             setOp([]byte("v1-nano")),
			timeout:        func(now time.Time) string { return now.UTC().Add(990 * time.Millisecond).Format(time.RFC3339Nano) },
			wantPresentNow: true,
			wantValNow:     []byte("v1-nano"),
			checkTTLNow:    true,
			checkBefore:    900 * time.Millisecond,
			wantPresentMid: true,
			wantValMid:     []byte("v1-nano"),
			checkAfter:     120 * time.Millisecond,
			wantPresentEnd: false,
		},
		{
			name:           "sub-second 250ms RFC3339Nano expires at 250ms",
			key:            "k",
			op:             setOp([]byte("subsec")),
			timeout:        func(now time.Time) string { return now.UTC().Add(250 * time.Millisecond).Format(time.RFC3339Nano) },
			wantPresentNow: true,
			wantValNow:     []byte("subsec"),
			checkTTLNow:    true,
			checkBefore:    200 * time.Millisecond,
			wantPresentMid: true,
			wantValMid:     []byte("subsec"),
			checkAfter:     75 * time.Millisecond,
			wantPresentEnd: false,
		},
		{
			name:           "2s whole-second RFC3339 with 320ms elapsed keeps fractional second",
			advanceBefore:  320 * time.Millisecond,
			key:            "k",
			op:             setOp([]byte("v2")),
			timeout:        func(now time.Time) string { return now.UTC().Add(2 * time.Second).Format(time.RFC3339) },
			wantPresentNow: true,
			wantValNow:     []byte("v2"),
			checkTTLNow:    true,
			checkBefore:    1500 * time.Millisecond,
			wantPresentMid: true,
			wantValMid:     []byte("v2"),
			checkAfter:     250 * time.Millisecond,
			wantPresentEnd: false,
		},
		{
			name:           "past deadline deletes existing key and does not store",
			seed:           true,
			seedVal:        []byte("old"),
			key:            "k",
			op:             setOp([]byte("expired")),
			timeout:        func(now time.Time) string { return now.UTC().Add(-10 * time.Millisecond).Format(time.RFC3339Nano) },
			wantPresentNow: false,
		},
		{
			name:           "exact-now deadline deletes existing key and does not store",
			seed:           true,
			seedVal:        []byte("old"),
			key:            "k",
			op:             setOp([]byte("expired-now")),
			timeout:        func(now time.Time) string { return now.UTC().Format(time.RFC3339Nano) },
			wantPresentNow: false,
		},
		{
			name:           "empty timeout stores permanent key and cancels previous TTL",
			seed:           true,
			seedVal:        []byte("temp"),
			seedTTL:        time.Second,
			key:            "k",
			op:             setOp([]byte("perm")),
			timeout:        func(time.Time) string { return "" },
			wantPresentNow: true,
			wantValNow:     []byte("perm"),
			checkTTLNow:    true,
			checkBefore:    500 * time.Millisecond,
			wantPresentMid: true,
			wantValMid:     []byte("perm"),
			checkAfter:     2 * time.Second,
			wantPresentEnd: true,
			wantValEnd:     []byte("perm"),
		},
		{
			name:    "invalid RFC3339 returns error and preserves existing key",
			seed:    true,
			seedVal: []byte("keep"),
			key:     "k",
			op:      setOp([]byte("bad")),
			timeout: func(time.Time) string { return "not-a-timestamp" },
			wantErr: true,
		},
	}

	for i := range cases {
		tc := cases[i]
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runTTLCase(t, &tc)
		})
	}
}

func TestInMemoryMExpire(t *testing.T) {
	t.Parallel()

	expireOp := func(val []byte) func(context.Context, *memorykv.Driver, string, string) error {
		return func(ctx context.Context, d *memorykv.Driver, key, rawTimeout string) error {
			return d.MExpire(ctx, kvTestItem{key: key, value: val, timeout: rawTimeout})
		}
	}

	cases := []ttlCase{
		{
			name:           "1s whole-second RFC3339 on permanent key preserves value and expires",
			seed:           true,
			seedVal:        []byte("keep-me"),
			advanceBefore:  350 * time.Millisecond,
			key:            "k",
			op:             expireOp(nil),
			timeout:        func(now time.Time) string { return now.UTC().Add(time.Second).Format(time.RFC3339) },
			wantPresentNow: true,
			wantValNow:     []byte("keep-me"),
			checkTTLNow:    true,
			checkBefore:    550 * time.Millisecond,
			wantPresentMid: true,
			wantValMid:     []byte("keep-me"),
			checkAfter:     150 * time.Millisecond,
			wantPresentEnd: false,
		},
		{
			name:           "shorten TTL updates TTL response and preserves stored value over request value",
			seed:           true,
			seedVal:        []byte("keep-me"),
			seedTTL:        10 * time.Second,
			key:            "k",
			op:             expireOp([]byte("ignored")),
			timeout:        func(now time.Time) string { return now.UTC().Add(1500 * time.Millisecond).Format(time.RFC3339Nano) },
			wantPresentNow: true,
			wantValNow:     []byte("keep-me"),
			checkTTLNow:    true,
			checkBefore:    1400 * time.Millisecond,
			wantPresentMid: true,
			wantValMid:     []byte("keep-me"),
			checkAfter:     200 * time.Millisecond,
			wantPresentEnd: false,
		},
		{
			name:           "extend TTL keeps key alive past original deadline",
			seed:           true,
			seedVal:        []byte("keep-me"),
			seedTTL:        time.Second,
			key:            "k",
			op:             expireOp(nil),
			timeout:        func(now time.Time) string { return now.UTC().Add(3 * time.Second).Format(time.RFC3339Nano) },
			wantPresentNow: true,
			wantValNow:     []byte("keep-me"),
			checkTTLNow:    true,
			checkBefore:    1500 * time.Millisecond,
			wantPresentMid: true,
			wantValMid:     []byte("keep-me"),
			checkAfter:     1600 * time.Millisecond,
			wantPresentEnd: false,
		},
		{
			name:           "past deadline deletes existing TTL key immediately",
			seed:           true,
			seedVal:        []byte("keep-me"),
			seedTTL:        10 * time.Second,
			key:            "k",
			op:             expireOp(nil),
			timeout:        func(now time.Time) string { return now.UTC().Add(-5 * time.Millisecond).Format(time.RFC3339Nano) },
			wantPresentNow: false,
		},
		{
			name:           "exact-now deadline deletes existing permanent key immediately",
			seed:           true,
			seedVal:        []byte("keep-me"),
			key:            "k",
			op:             expireOp(nil),
			timeout:        func(now time.Time) string { return now.UTC().Format(time.RFC3339Nano) },
			wantPresentNow: false,
		},
		{
			name:           "missing key is a no-op and does not create an entry",
			key:            "missing",
			op:             expireOp(nil),
			timeout:        func(now time.Time) string { return now.UTC().Add(5 * time.Second).Format(time.RFC3339Nano) },
			wantPresentNow: false,
		},
		{
			name:           "already expired key is a no-op and is not resurrected",
			seed:           true,
			seedVal:        []byte("ephemeral"),
			seedTTL:        200 * time.Millisecond,
			advanceBefore:  300 * time.Millisecond,
			key:            "k",
			op:             expireOp(nil),
			timeout:        func(now time.Time) string { return now.UTC().Add(5 * time.Second).Format(time.RFC3339Nano) },
			wantPresentNow: false,
		},
		{
			name:    "empty timeout returns error and preserves existing key",
			seed:    true,
			seedVal: []byte("keep-me"),
			key:     "k",
			op:      expireOp(nil),
			timeout: func(time.Time) string { return "" },
			wantErr: true,
		},
		{
			name:    "empty key returns error",
			key:     "   ",
			op:      expireOp(nil),
			timeout: func(now time.Time) string { return now.UTC().Add(time.Second).Format(time.RFC3339) },
			wantErr: true,
		},
		{
			name:    "invalid RFC3339 returns error and preserves existing key",
			seed:    true,
			seedVal: []byte("keep-me"),
			key:     "k",
			op:      expireOp(nil),
			timeout: func(time.Time) string { return "bad-time" },
			wantErr: true,
		},
	}

	for i := range cases {
		tc := cases[i]
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runTTLCase(t, &tc)
		})
	}
}

func TestInMemoryNoPerKeyGoroutines(t *testing.T) {
	ctx := t.Context()
	d := newTestMemoryDriver(t)

	before := runtime.NumGoroutine()
	deadline := time.Now().UTC().Add(10 * time.Minute).Format(time.RFC3339)

	for i := range 1_000 {
		require.NoError(t, d.Set(ctx, kvTestItem{
			key:     "k-" + strconv.Itoa(i),
			value:   []byte("v"),
			timeout: deadline,
		}))
	}

	after := runtime.NumGoroutine()
	assert.LessOrEqual(t, after-before, 5)
}

func TestInMemoryLifecycleAndConcurrency(t *testing.T) {
	t.Parallel()

	t.Run("overwrite at expiry boundary does not delete replacement", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			d := newTestMemoryDriver(t)

			t1 := time.Now().UTC().Add(500 * time.Millisecond).Format(time.RFC3339Nano)
			require.NoError(t, d.Set(ctx, kvTestItem{key: "k", value: []byte("v1"), timeout: t1}))

			time.Sleep(500 * time.Millisecond)

			t2 := time.Now().UTC().Add(5 * time.Second).Format(time.RFC3339Nano)
			require.NoError(t, d.Set(ctx, kvTestItem{key: "k", value: []byte("v2"), timeout: t2}))
			synctest.Wait()

			time.Sleep(time.Second)
			synctest.Wait()

			val, err := d.Get(ctx, "k")
			require.NoError(t, err)
			assert.Equal(t, []byte("v2"), val)

			time.Sleep(4 * time.Second)
			synctest.Wait()

			has, err := d.Has(ctx, "k")
			require.NoError(t, err)
			assert.False(t, has["k"])
		})
	})

	t.Run("concurrent mutations clear and repeated stop do not race or panic", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		d := memorykv.NewInMemoryDriver(slog.New(slog.DiscardHandler), nil)

		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				key := "k-" + strconv.Itoa(i%3)
				for range 200 {
					ttl := time.Now().UTC().Add(5 * time.Millisecond).Format(time.RFC3339Nano)
					_ = d.Set(ctx, kvTestItem{key: key, value: []byte("v"), timeout: ttl})
					_ = d.MExpire(ctx, kvTestItem{key: key, timeout: ttl})
					_, _ = d.Get(ctx, key)
					_, _ = d.Has(ctx, key)
					_, _ = d.TTL(ctx, key)
				}
			})
		}

		wg.Go(func() {
			for range 50 {
				_ = d.Clear(ctx)
			}
		})

		wg.Wait()

		assert.NotPanics(t, func() {
			d.Stop(ctx)
			d.Stop(ctx)
		})
	})
}
