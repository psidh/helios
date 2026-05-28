package main

import (
  "context"
  "fmt"
  "log"
  "net/http"
  "os"
  "os/signal"
  "syscall"
  "time"

  "github.com/psidh/helios/internal/server"
  "github.com/psidh/helios/internal/store"
)

type Config struct {
  Port string
}

func main() {
  port := os.Getenv("PORT")
  if port == "" {
    port = "1902"
  }
  store := store.NewStore()

  handler := server.NewHandler(store)

  store.StartCleanUp(15 * time.Second)

  mux := http.NewServeMux()

  mux.HandleFunc("/put", handler.PutHandler)
  mux.HandleFunc("/get", handler.GetHandler)
  mux.HandleFunc("/delete", handler.DeleteHandler)
  mux.HandleFunc("/health", server.HealthHandler)
  server := &http.Server{
    Addr:    ":" + port,
    Handler: mux,
  }

  go func() {

    fmt.Println("server running on :1902")

    err := server.ListenAndServe()

    if err != nil && err != http.ErrServerClosed {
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

  err := server.Shutdown(ctx)

  if err != nil {
    log.Fatal(err)
  }

  log.Println("server exited properly")
}
