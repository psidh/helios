package cache

import "time"

const (
	Older    = -1
	Equal    = 0
	Newer    = 1
	Conflict = 2
)

type Cache interface {
	Put(key, value string, ttl int64)
	Get(key string) (string, bool)
	Delete(key string)
	StartCleanUp(interval time.Duration)
	Snapshot() []Item
	Restore(item Item)
	GetItem(key string) (*Item, bool)
	UpdateItem(key string, fn func(*Item)) error
}

type Item struct {
	Key         string
	Value       string
	ExpiresAt   int64
	Freq        int
	VectorClock VectorClock
}
