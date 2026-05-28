package store

import (
	"log"
	"sync"
	"time"
)

type Store struct {
	mu   sync.RWMutex
	data map[string]Item
}
type Item struct {
	Value     string
	ExpiresAt int64
}

func NewStore() *Store {
	return &Store{
		data: make(map[string]Item),
	}
}

func (st *Store) Put(key, value string, ttl int64) {

	st.mu.Lock()
	defer st.mu.Unlock()

	expiresAt := int64(0)

	if ttl > 0 {
		expiresAt = time.Now().
			Add(time.Duration(ttl) * time.Second).
			Unix()
	}

	item := Item{
		Value:     value,
		ExpiresAt: expiresAt,
	}

	st.data[key] = item
}
func (st *Store) Get(key string) (string, bool) {
	st.mu.Lock()
	defer st.mu.Unlock()

	val, ok := st.data[key]

	if !ok {
		return "", false
	}

	if val.ExpiresAt != 0 &&
		time.Now().Unix() > val.ExpiresAt {
		delete(st.data, key)
		log.Println("removed expired key")

		return "", false
	}

	return val.Value, true
}

func (st *Store) Delete(key string) {
	st.mu.Lock()
	defer st.mu.Unlock()

	_, ok := st.data[key]

	if !ok {
		return
	}

	delete(st.data, key)
}

func (st *Store) StartCleanUp(interval time.Duration) {
	ticker := time.NewTicker(interval)

	go func() {
		for range ticker.C {
			st.mu.Lock()

			for key, item := range st.data {
				if item.ExpiresAt != 0 && time.Now().Unix() > item.ExpiresAt {
					delete(st.data, key)
				}
			}
			st.mu.Unlock()

		}
	}()
}
