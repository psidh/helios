package cache

import (
	"container/list"
	"log"
	"sync"
	"time"
)

type LRUCache struct {
	mu       sync.RWMutex
	data     map[string]*list.Element
	eviction *list.List
	capacity int
	size     int
}

type LRUItem struct {
	Key       string
	Value     string
	ExpiresAt int64
}

func NewLRUCache(capacity int) *LRUCache {
	return &LRUCache{
		data:     make(map[string]*list.Element),
		eviction: list.New(),
		capacity: capacity,
		size:     0,
	}
}

func (lru *LRUCache) Put(key, value string, ttl int64) {

	lru.mu.Lock()
	defer lru.mu.Unlock()

	expiresAt := int64(0)

	if ttl > 0 {
		expiresAt = time.Now().
			Add(time.Duration(ttl) * time.Second).
			Unix()
	}

	element, ok := lru.data[key]

	if ok {

		item := element.Value.(*LRUItem)

		item.Value = value
		item.ExpiresAt = expiresAt

		lru.eviction.MoveToFront(element)
		return
	}

	if lru.size >= lru.capacity {
		lru.evictLastUsed()
	}

	item := &LRUItem{
		Key:       key,
		Value:     value,
		ExpiresAt: expiresAt,
	}

	node := lru.eviction.PushFront(item)
	lru.data[key] = node

	lru.size++
}

func (lru *LRUCache) Get(key string) (string, bool) {

	lru.mu.Lock()
	defer lru.mu.Unlock()

	element, ok := lru.data[key]

	if !ok {
		return "", false
	}

	item := element.Value.(*LRUItem)

	if item.ExpiresAt != 0 &&
		time.Now().Unix() > item.ExpiresAt {

		lru.eviction.Remove(element)

		delete(lru.data, key)

		lru.size--

		return "", false
	}

	lru.eviction.MoveToFront(element)

	return item.Value, true
}

func (lru *LRUCache) Delete(key string) {

	lru.mu.Lock()
	defer lru.mu.Unlock()

	element, ok := lru.data[key]

	if !ok {
		return
	}

	item := element.Value.(*LRUItem)

	delete(lru.data, item.Key)

	lru.eviction.Remove(element)

	lru.size--
}

func (lru *LRUCache) StartCleanUp(interval time.Duration) {

	ticker := time.NewTicker(interval)

	go func() {

		for range ticker.C {

			lru.mu.Lock()

			for key, element := range lru.data {

				item := element.Value.(*LRUItem)

				if item.ExpiresAt != 0 &&
					time.Now().Unix() > item.ExpiresAt {

					lru.eviction.Remove(element)

					delete(lru.data, key)
					log.Println("Deleted Expired key : %v", item.Key)
					lru.size--
				}
			}

			lru.mu.Unlock()
		}
	}()
}

func (lru *LRUCache) evictLastUsed() {

	back := lru.eviction.Back()

	if back != nil {

		item := back.Value.(*LRUItem)
		delete(lru.data, item.Key)
		lru.eviction.Remove(back)
		lru.size--
	}
}
