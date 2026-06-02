package cache

import (
	"container/list"
	"fmt"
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

func NewLRUCache(capacity int) *LRUCache {
	return &LRUCache{
		data:     make(map[string]*list.Element),
		eviction: list.New(),
		capacity: capacity,
		size:     0,
	}
}

func (lru *LRUCache) Restore(item Item) {

	lru.mu.Lock()
	defer lru.mu.Unlock()

	if element, ok := lru.data[item.Key]; ok {

		existing := element.Value.(*Item)

		existing.Value = item.Value
		existing.ExpiresAt = item.ExpiresAt

		lru.eviction.MoveToFront(element)

		return
	}

	if lru.size >= lru.capacity {
		lru.evictLastUsed()
	}

	lruItem := &Item{
		Key:         item.Key,
		Value:       item.Value,
		ExpiresAt:   item.ExpiresAt,
		VectorClock: item.VectorClock,
	}

	element := lru.eviction.PushFront(lruItem)

	lru.data[item.Key] = element

	lru.size++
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

		item := element.Value.(*Item)

		item.Value = value
		item.ExpiresAt = expiresAt

		lru.eviction.MoveToFront(element)
		return
	}

	if lru.size >= lru.capacity {
		lru.evictLastUsed()
	}

	item := &Item{
		Key:       key,
		Value:     value,
		ExpiresAt: expiresAt,
		VectorClock: make(
			VectorClock,
		),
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

	item := element.Value.(*Item)

	if item.ExpiresAt != 0 &&
		time.Now().Unix() >= item.ExpiresAt {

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

	item := element.Value.(*Item)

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

				item := element.Value.(*Item)

				if item.ExpiresAt != 0 &&
					time.Now().Unix() >= item.ExpiresAt {

					lru.eviction.Remove(element)

					delete(lru.data, key)
					log.Println("Deleted Expired key :", item.Key)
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

		item := back.Value.(*Item)
		delete(lru.data, item.Key)
		lru.eviction.Remove(back)
		lru.size--
	}
}

func (lru *LRUCache) Snapshot() []Item {
	res := make([]Item, 0)
	return res
}

func (lru *LRUCache) GetItem(key string) (*Item, bool) {
	element, ok := lru.data[key]
	if !ok {
		return nil, false
	}
	item := element.Value.(*Item)

	return item, true
}

func (lru *LRUCache) UpdateItem(
	key string,
	fn func(*Item),
) error {

	lru.mu.Lock()
	defer lru.mu.Unlock()

	element, ok := lru.data[key]
	if !ok {
		return fmt.Errorf(
			"key not found",
		)
	}

	item := element.Value.(*Item)

	fn(item)

	return nil
}
