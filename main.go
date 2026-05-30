package main

import (
  "context"
  "errors"
  "fmt"
  "log"
  "net/http"
  "os"
  "os/signal"
  "strconv"
  "syscall"
  "time"

  "github.com/joho/godotenv"
  "github.com/psidh/helios/internal/cache"
  "github.com/psidh/helios/internal/server"
  "github.com/psidh/helios/internal/wal"
)

func main() {
  err := godotenv.Load()
  if err != nil {
    log.Println("no .env file found")
  }

  port := os.Getenv("PORT")
  capacityStr := os.Getenv("CAPACITY")
  eviction := os.Getenv("EVICTION")
  capacity, err := strconv.Atoi(capacityStr)
  if err != nil {
    log.Fatal(err)
  }

  if port == "" {
    port = "1902"
  }
  var st cache.Cache

  if eviction == "LRU" {
    st = cache.NewLRUCache(capacity)
  } else {
    st = cache.NewLFUStore(capacity)
  }
  walManager, err := wal.NewWAL("wal.log")
  defer func(walManager *wal.Manager) {
    err := walManager.Close()
    if err != nil {
      log.Println(err.Error())
    }
  }(walManager)

  if err != nil {
    log.Fatal(err)
  }
  _err := wal.Recover("wal.log", st)
  if _err != nil {
    capacity = 100
  }
  handler := server.NewHandler(st, walManager)
  st.StartCleanUp(5 * time.Second)

  mux := http.NewServeMux()

  mux.HandleFunc("/put", handler.PutHandler)
  mux.HandleFunc("/get", handler.GetHandler)
  mux.HandleFunc("/delete", handler.DeleteHandler)
  mux.HandleFunc("/health", server.HealthHandler)
  helios := &http.Server{
    Addr:    ":" + port,
    Handler: mux,
  }

  go func() {

    fmt.Printf("Helios running on %v\n", port)

    err := helios.ListenAndServe()

    if err != nil && !errors.Is(err, http.ErrServerClosed) {
      log.Fatal(err)
    }
  }()

  quit := make(chan os.Signal, 1)

  signal.Notify(quit, os.Interrupt, syscall.SIGTERM)

  <-quit

  log.Println("shutting down server...")

  ctx, cancel := context.WithTimeout(
    context.Background(),
    5*time.Second,
  )

  defer cancel()

  errorShutdown := helios.Shutdown(ctx)

  if errorShutdown != nil {
    log.Fatal(errorShutdown)
  }

  log.Println("server exited properly")
}

//http://localhost:1902/get?key=sidharth
