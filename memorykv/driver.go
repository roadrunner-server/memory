package memorykv

import (
	"context"
	"log/slog"
	"strings"

	"github.com/roadrunner-server/api-plugins/v6/kv"
	"github.com/roadrunner-server/errors"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const (
	tracerName = "inmemory"
)

type Driver struct {
	heap   *hmap
	tracer *sdktrace.TracerProvider
	log    *slog.Logger
}

func NewInMemoryDriver(log *slog.Logger, tracer *sdktrace.TracerProvider) *Driver {
	if tracer == nil {
		tracer = sdktrace.NewTracerProvider()
	}

	return &Driver{
		heap:   newHMap(log),
		log:    log,
		tracer: tracer,
	}
}

func (d *Driver) Has(ctx context.Context, keys ...string) (map[string]bool, error) {
	const op = errors.Op("in_memory_plugin_has")

	_, span := d.tracer.Tracer(tracerName).Start(ctx, "inmemory:has")
	defer span.End()

	if len(keys) == 0 {
		span.RecordError(errors.Str("no keys provided"))
		return nil, errors.E(op, errors.NoKeys)
	}

	m := make(map[string]bool, len(keys))
	for _, k := range keys {
		if strings.TrimSpace(k) == "" {
			return nil, errors.E(op, errors.EmptyKey)
		}

		if _, ok := d.heap.Get(k); ok {
			m[k] = true
		}
	}

	return m, nil
}

func (d *Driver) Get(ctx context.Context, key string) ([]byte, error) {
	const op = errors.Op("in_memory_plugin_get")

	_, span := d.tracer.Tracer(tracerName).Start(ctx, "inmemory:get")
	defer span.End()

	keyTrimmed := strings.TrimSpace(key)
	if keyTrimmed == "" {
		span.RecordError(errors.Str("empty key"))
		return nil, errors.E(op, errors.EmptyKey)
	}

	if data, exist := d.heap.Get(key); exist {
		return data.Value(), nil
	}

	return nil, nil
}

func (d *Driver) MGet(ctx context.Context, keys ...string) (map[string][]byte, error) {
	const op = errors.Op("in_memory_plugin_mget")
	_, span := d.tracer.Tracer(tracerName).Start(ctx, "inmemory:mget")
	defer span.End()

	if len(keys) == 0 {
		span.RecordError(errors.Str("no keys provided"))
		return nil, errors.E(op, errors.NoKeys)
	}

	m := make(map[string][]byte, len(keys))
	for _, k := range keys {
		if strings.TrimSpace(k) == "" {
			span.RecordError(errors.Str("empty key"))
			return nil, errors.E(op, errors.EmptyKey)
		}

		if value, ok := d.heap.Get(k); ok {
			m[k] = value.Value()
		}
	}

	return m, nil
}

func (d *Driver) Set(ctx context.Context, items ...kv.Item) error {
	const op = errors.Op("in_memory_plugin_set")
	_, span := d.tracer.Tracer(tracerName).Start(ctx, "inmemory:set")
	defer span.End()

	if len(items) == 0 {
		span.RecordError(errors.Str("no items provided"))
		return errors.E(op, errors.NoKeys)
	}

	for _, it := range items {
		if it == nil {
			continue
		}

		if it.Timeout() == "" {
			d.log.Debug("saving item without TTL", "key", it.Key())
			d.heap.Set(it.Key(), it.Value(), expiration{})
			continue
		}

		exp, err := parseExpiration(it.Timeout())
		if err != nil {
			span.RecordError(err)
			return errors.E(op, err)
		}

		if exp.ttl <= 0 {
			d.log.Debug("TTL already expired, skipping item", "key", it.Key(), "ttl", it.Timeout())
			d.heap.Delete(it.Key())
			continue
		}

		d.log.Debug("saving item with TTL", "key", it.Key(), "ttl", it.Timeout())
		d.heap.Set(it.Key(), it.Value(), exp)
	}

	return nil
}

// MExpire updates the expiration time for existing keys.
func (d *Driver) MExpire(ctx context.Context, items ...kv.Item) error {
	const op = errors.Op("in_memory_plugin_mexpire")
	_, span := d.tracer.Tracer(tracerName).Start(ctx, "inmemory:mexpire")
	defer span.End()

	for _, it := range items {
		if it == nil {
			continue
		}

		if it.Timeout() == "" || strings.TrimSpace(it.Key()) == "" {
			span.RecordError(errors.Str("timeout for MExpire is empty or key is empty"))
			return errors.E(op, errors.Str("timeout for MExpire is empty or key is empty"))
		}

		exp, err := parseExpiration(it.Timeout())
		if err != nil {
			span.RecordError(err)
			return errors.E(op, err)
		}

		if exp.ttl <= 0 {
			d.log.Debug("TTL already expired for MExpire, deleting item", "key", it.Key(), "ttl", it.Timeout())
			d.heap.Delete(it.Key())
			continue
		}

		d.heap.Expire(it.Key(), exp)
	}

	return nil
}

func (d *Driver) TTL(ctx context.Context, keys ...string) (map[string]string, error) {
	const op = errors.Op("in_memory_plugin_ttl")
	_, span := d.tracer.Tracer(tracerName).Start(ctx, "inmemory:ttl")
	defer span.End()

	if len(keys) == 0 {
		span.RecordError(errors.Str("no keys provided"))
		return nil, errors.E(op, errors.NoKeys)
	}

	m := make(map[string]string, len(keys))
	for _, k := range keys {
		if strings.TrimSpace(k) == "" {
			span.RecordError(errors.Str("empty key"))
			return nil, errors.E(op, errors.EmptyKey)
		}

		if item, ok := d.heap.Get(k); ok {
			m[k] = item.Timeout()
		}
	}

	return m, nil
}

func (d *Driver) Delete(ctx context.Context, keys ...string) error {
	const op = errors.Op("in_memory_plugin_delete")
	_, span := d.tracer.Tracer(tracerName).Start(ctx, "inmemory:delete")
	defer span.End()

	if len(keys) == 0 {
		span.RecordError(errors.Str("no keys provided"))
		return errors.E(op, errors.NoKeys)
	}

	for _, key := range keys {
		if strings.TrimSpace(key) == "" {
			span.RecordError(errors.Str("empty key"))
			return errors.E(op, errors.EmptyKey)
		}
	}

	for _, key := range keys {
		d.heap.Delete(key)
	}

	return nil
}

func (d *Driver) Clear(ctx context.Context) error {
	_, span := d.tracer.Tracer(tracerName).Start(ctx, "inmemory:clear")
	defer span.End()

	d.heap.Clean()

	return nil
}

func (d *Driver) Stop(_ context.Context) {
	d.heap.Clean()
}
