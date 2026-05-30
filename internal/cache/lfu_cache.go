package cache

import (
  "container/list"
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

type LFUItem struct {
  Key       string
  Value     string
  ExpiresAt int64
  Freq      int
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
    item := element.Value.(*LFUItem)
    item.Value = value
    item.ExpiresAt = expiresAt
    lfu.promote(item, element)
    return
  }

  if lfu.size >= lfu.capacity {
    victim := lfu.freqMap[lfu.minFreq].Back()

    if victim != nil {
      victimItem := victim.Value.(*LFUItem)
      lfu.freqMap[lfu.minFreq].Remove(victim)
      delete(lfu.data, victimItem.Key)
      lfu.size--
    }
  }

  newItem := &LFUItem{
    Key:       key,
    Value:     value,
    ExpiresAt: expiresAt,
    Freq:      1,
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

  item := element.Value.(*LFUItem)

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
    item := element.Value.(*LFUItem)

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

        item := element.Value.(*LFUItem)

        if lfu.isExpired(item) {
          lfu.removeItem(item, element)
        }
      }

      lfu.mu.Unlock()
    }
  }()
}

func (lfu *LFUCache) promote(item *LFUItem, element *list.Element) {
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

func (lfu *LFUCache) removeItem(item *LFUItem, element *list.Element) {

  oldFreq := item.Freq

  lfu.freqMap[oldFreq].Remove(element)

  if lfu.minFreq == oldFreq &&
    lfu.freqMap[oldFreq].Len() == 0 {
    lfu.minFreq++
  }

  delete(lfu.data, item.Key)
  lfu.size--
}

func (lfu *LFUCache) isExpired(item *LFUItem) bool {

  return item.ExpiresAt != 0 &&
    time.Now().Unix() > item.ExpiresAt
}
