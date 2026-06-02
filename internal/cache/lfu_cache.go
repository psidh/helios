package cache

import (
	"container/list"
	"fmt"
	"log"
	"sync"
	"time"
)

type LFUCache struct {
	mu       sync.RWMutex
	data     map[string]*list.Element
	freqMap  map[int]*list.List
	minFreq  int
	size     int
	capacity int
}

func NewLFUStore(capacity int) *LFUCache {
	return &LFUCache{
		mu:       sync.RWMutex{},
		data:     map[string]*list.Element{},
		freqMap:  map[int]*list.List{},
		minFreq:  0,
		size:     0,
		capacity: capacity,
	}
}

func (lfu *LFUCache) Restore(item Item) {

	lfu.mu.Lock()
	defer lfu.mu.Unlock()

	if lfu.capacity == 0 {
		return
	}

	if _, ok := lfu.freqMap[item.Freq]; !ok {
		lfu.freqMap[item.Freq] = list.New()
	}

	lfuItem := &Item{
		Key:         item.Key,
		Value:       item.Value,
		ExpiresAt:   item.ExpiresAt,
		Freq:        item.Freq,
		VectorClock: item.VectorClock,
	}

	element := lfu.freqMap[item.Freq].PushBack(lfuItem)

	lfu.data[item.Key] = element

	if lfu.minFreq == 0 ||
		item.Freq < lfu.minFreq {
		lfu.minFreq = item.Freq
	}
	lfu.size++
}

func (lfu *LFUCache) Put(key, value string, ttl int64) {
	if lfu.capacity == 0 {
		return
	}
	lfu.mu.Lock()
	defer lfu.mu.Unlock()

	expiresAt := int64(0)

	if ttl > 0 {
		expiresAt = time.Now().
			Add(time.Duration(ttl) * time.Second).
			Unix()
	}

	if element, ok := lfu.data[key]; ok {
		item := element.Value.(*Item)
		item.Value = value
		item.ExpiresAt = expiresAt
		lfu.promote(item, element)
		return
	}

	if lfu.size >= lfu.capacity {
		victim := lfu.freqMap[lfu.minFreq].Back()

		if victim != nil {
			victimItem := victim.Value.(*Item)
			lfu.freqMap[lfu.minFreq].Remove(victim)
			delete(lfu.data, victimItem.Key)
			lfu.size--
		}
	}

	newItem := &Item{
		Key:       key,
		Value:     value,
		ExpiresAt: expiresAt,
		Freq:      1,
		VectorClock: make(
			VectorClock,
		),
	}

	if _, ok := lfu.freqMap[1]; !ok {
		lfu.freqMap[1] = list.New()
	}

	newElement := lfu.freqMap[1].PushBack(newItem)
	lfu.data[key] = newElement
	lfu.minFreq = 1
	lfu.size++
	return
}

func (lfu *LFUCache) Get(key string) (string, bool) {

	lfu.mu.Lock()
	defer lfu.mu.Unlock()

	element, ok := lfu.data[key]

	if !ok {
		return "", false
	}

	item := element.Value.(*Item)

	if lfu.isExpired(item) {
		lfu.removeItem(item, element)
		return "", false
	}

	lfu.promote(item, element)

	return item.Value, true
}

func (lfu *LFUCache) Delete(key string) {
	lfu.mu.Lock()
	defer lfu.mu.Unlock()

	if lfu.size == 0 || lfu.capacity == 0 {
		return
	}

	if element, ok := lfu.data[key]; ok {
		item := element.Value.(*Item)

		lfu.removeItem(item, element)
		return
	}
}

func (lfu *LFUCache) StartCleanUp(interval time.Duration) {

	ticker := time.NewTicker(interval)

	go func() {

		for range ticker.C {

			lfu.mu.Lock()

			for _, element := range lfu.data {

				item := element.Value.(*Item)

				if lfu.isExpired(item) {
					lfu.removeItem(item, element)
				}
			}

			lfu.mu.Unlock()
		}
	}()
}

func (lfu *LFUCache) promote(item *Item, element *list.Element) {
	oldFreq := item.Freq

	lfu.freqMap[oldFreq].Remove(element)

	if lfu.minFreq == oldFreq &&
		lfu.freqMap[oldFreq].Len() == 0 {
		lfu.minFreq++
	}
	item.Freq++
	if _, ok := lfu.freqMap[item.Freq]; !ok {
		lfu.freqMap[item.Freq] = list.New()
	}
	newElement := lfu.freqMap[item.Freq].PushBack(item)
	lfu.data[item.Key] = newElement
}

func (lfu *LFUCache) removeItem(item *Item, element *list.Element) {

	oldFreq := item.Freq

	lfu.freqMap[oldFreq].Remove(element)

	if lfu.minFreq == oldFreq &&
		lfu.freqMap[oldFreq].Len() == 0 {
		lfu.minFreq++
	}

	delete(lfu.data, item.Key)
	lfu.size--
}

func (lfu *LFUCache) isExpired(item *Item) bool {

	return item.ExpiresAt != 0 &&
		time.Now().Unix() >= item.ExpiresAt
}

func (lfu *LFUCache) Snapshot() []Item {

	ans := make([]Item, 0)

	for _, dd := range lfu.data {
		item := dd.Value.(*Item)
		ans = append(ans, *item)
	}
	return ans
}

func (lfu *LFUCache) GetItem(key string) (*Item, bool) {

	element, ok := lfu.data[key]
	if !ok {
		log.Println(ok)
	}

	item := element.Value.(*Item)

	if item != nil {
		return item, true
	}
	return nil, false
}

func (lfu *LFUCache) UpdateItem(
	key string,
	fn func(*Item),
) error {

	lfu.mu.Lock()
	defer lfu.mu.Unlock()

	element, ok := lfu.data[key]
	if !ok {
		return fmt.Errorf(
			"key not found",
		)
	}

	item := element.Value.(*Item)

	fn(item)

	return nil
}
