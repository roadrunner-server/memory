package memorykv

import "time"

type Item struct {
	key     string
	value   []byte
	timeout string
	expires time.Time
	timer   *time.Timer
}

func (i *Item) Key() string {
	return i.key
}

func (i *Item) Value() []byte {
	return i.value
}

func (i *Item) Timeout() string {
	return i.timeout
}

func (i *Item) expired(now time.Time) bool {
	return !i.expires.IsZero() && !now.Before(i.expires)
}
