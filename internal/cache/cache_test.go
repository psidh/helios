package cache

import (
  "fmt"
  "sync"
  "testing"
  "time"
)

func runCacheTests(
  t *testing.T,
  create func() Cache,
) {

  t.Run("PutGet", func(t *testing.T) {

    store := create()

    store.Put("name", "helios", 0)

    val, ok := store.Get("name")

    if !ok {
      t.Fatal("expected key to exist")
    }

    if val != "helios" {
      t.Fatalf(
        "expected helios got %s",
        val,
      )
    }
  })

  t.Run("Delete", func(t *testing.T) {

    store := create()

    store.Put("a", "b", 0)

    store.Delete("a")

    _, ok := store.Get("a")

    if ok {
      t.Fatal("expected key to be deleted")
    }
  })

  t.Run("TTLExpiry", func(t *testing.T) {

    store := create()

    store.Put("temp", "value", 1)

    time.Sleep(1100 * time.Millisecond)

    _, ok := store.Get("temp")

    if ok {
      t.Fatal("expected key to expire")
    }
  })

  t.Run("Cleanup", func(t *testing.T) {

    store := create()

    store.Put("x", "y", 1)

    store.StartCleanUp(
      100 * time.Millisecond,
    )

    time.Sleep(2 * time.Second)

    _, ok := store.Get("x")

    if ok {
      t.Fatal(
        "expected cleanup to remove key",
      )
    }
  })

  t.Run("OverwriteValue", func(t *testing.T) {

    store := create()

    store.Put("a", "1", 0)
    store.Put("a", "2", 0)

    val, ok := store.Get("a")

    if !ok {
      t.Fatal("expected key")
    }

    if val != "2" {
      t.Fatalf(
        "expected 2 got %s",
        val,
      )
    }
  })

  t.Run("MissingKey", func(t *testing.T) {

    store := create()

    _, ok := store.Get("missing")

    if ok {
      t.Fatal(
        "expected missing key",
      )
    }
  })

  t.Run("ConcurrentAccess", func(t *testing.T) {

    store := create()

    var wg sync.WaitGroup

    for i := 0; i < 100; i++ {

      wg.Add(1)

      go func(i int) {

        defer wg.Done()

        key := fmt.Sprintf(
          "key-%d",
          i,
        )

        store.Put(
          key,
          "value",
          0,
        )

        store.Get(key)
        store.Delete(key)

      }(i)
    }

    wg.Wait()
  })
}

func TestLRUCache(t *testing.T) {

  runCacheTests(
    t,
    func() Cache {
      return NewLRUCache(100)
    },
  )
}

func TestLFUCache(t *testing.T) {

  runCacheTests(
    t,
    func() Cache {
      return NewLFUStore(100)
    },
  )
}
