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

	"github.com/psidh/helios/internal/cache"
	"github.com/psidh/helios/internal/server"
)

func main() {
	port := os.Getenv("PORT")
	capacityStr := os.Getenv("CAPACITY")
	eviction := os.Getenv("EVICTION")
	capacity, err := strconv.Atoi(capacityStr)

	if err != nil {
		capacity = 100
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
	handler := server.NewHandler(st)

	st.StartCleanUp(15 * time.Second)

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

		fmt.Println("server running on :1902")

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
