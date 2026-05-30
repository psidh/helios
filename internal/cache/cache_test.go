package cache

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestPutGet(t *testing.T) {

	store := NewStore(5)

	store.Put("name", "helios", 0)

	val, ok := store.Get("name")

	if !ok {
		t.Fatal("expected key to exist")
	}

	if val != "helios" {
		t.Fatal("unexpected value")
	}
}
func TestDelete(t *testing.T) {

	store := NewStore(5)

	store.Put("a", "b", 0)

	store.Delete("a")

	_, ok := store.Get("a")

	if ok {
		t.Fatal("expected key to be deleted")
	}
}

func TestTTLExpiry(t *testing.T) {

	store := NewStore(5)

	store.Put("temp", "value", 1)

	time.Sleep(2 * time.Second)

	_, ok := store.Get("temp")

	if ok {
		t.Fatal("expected key to expire")
	}
}
func TestCleanup(t *testing.T) {

	store := NewStore(5)

	store.Put("x", "y", 1)

	store.StartCleanUp(1 * time.Second)

	time.Sleep(3 * time.Second)

	_, ok := store.Get("x")

	if ok {
		t.Fatal("expected cleanup to remove key")
	}
}

func TestConcurrentAccess(t *testing.T) {

	store := NewStore(5)

	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {

		wg.Add(1)

		go func(i int) {

			defer wg.Done()

			key := fmt.Sprintf("key-%d", i)

			store.Put(key, "value", 0)

			store.Get(key)

		}(i)
	}

	wg.Wait()
}
