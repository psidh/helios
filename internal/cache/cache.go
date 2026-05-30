package cache

import "time"

type Cache interface {
	Put(key, value string, ttl int64)
	Get(key string) (string, bool)
	Delete(key string)
	StartCleanUp(interval time.Duration)
}
