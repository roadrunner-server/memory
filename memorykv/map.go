package memorykv

import (
	"log/slog"
	"maps"
	"sync"
	"time"
)

type expiration struct {
	raw      string
	deadline time.Time
	ttl      time.Duration
}

func parseExpiration(raw string) (expiration, error) {
	deadline, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return expiration{}, err
	}

	return expiration{
		raw:      raw,
		deadline: deadline,
		ttl:      time.Until(deadline),
	}, nil
}

type hmap struct {
	mu    sync.RWMutex
	items map[string]*Item
	log   *slog.Logger
}

func newHMap(log *slog.Logger) *hmap {
	return &hmap{
		items: make(map[string]*Item, 10),
		log:   log,
	}
}

func (h *hmap) Get(key string) (*Item, bool) {
	h.mu.RLock()
	item, ok := h.items[key]
	h.mu.RUnlock()

	if !ok || item == nil || item.expired(time.Now()) {
		return nil, false
	}

	return item, true
}

func (h *hmap) Set(key string, value []byte, exp expiration) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.stopTimerLocked(key)
	h.setLocked(key, value, exp)
}

func (h *hmap) Expire(key string, exp expiration) {
	h.mu.Lock()
	defer h.mu.Unlock()

	prev, ok := h.items[key]
	if !ok || prev == nil {
		return
	}

	if prev.timer != nil {
		prev.timer.Stop()
	}

	if prev.expired(time.Now()) {
		delete(h.items, key)
		return
	}

	h.setLocked(key, prev.value, exp)
}

func (h *hmap) Delete(key string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.stopTimerLocked(key)
	delete(h.items, key)
}

func (h *hmap) Clean() {
	h.mu.Lock()
	defer h.mu.Unlock()

	for v := range maps.Values(h.items) {
		if v != nil && v.timer != nil {
			v.timer.Stop()
		}
	}

	clear(h.items)
}

func (h *hmap) setLocked(key string, value []byte, exp expiration) {
	item := &Item{
		key:     key,
		value:   value,
		timeout: exp.raw,
		expires: exp.deadline,
	}
	if exp.ttl > 0 {
		item.timer = time.AfterFunc(exp.ttl, func() {
			h.expire(key, item, exp.ttl)
		})
	}

	h.items[key] = item
}

func (h *hmap) stopTimerLocked(key string) {
	if prev := h.items[key]; prev != nil && prev.timer != nil {
		prev.timer.Stop()
	}
}

func (h *hmap) expire(key string, target *Item, ttl time.Duration) {
	h.mu.Lock()
	cur, ok := h.items[key]
	if !ok || cur != target {
		h.mu.Unlock()
		return
	}
	delete(h.items, key)
	h.mu.Unlock()

	h.log.Debug("ttl expired", "id", key, "ttl", ttl)
}
