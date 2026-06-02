package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/psidh/helios/internal/cache"
	"github.com/psidh/helios/internal/cluster"
	pb "github.com/psidh/helios/internal/cluster/proto"
	"github.com/psidh/helios/internal/server"
	"github.com/psidh/helios/internal/wal"
	"google.golang.org/grpc"
)

func main() {
	err := godotenv.Load()
	if err != nil {
		log.Println("no .env file found")
	}

	port := os.Getenv("PORT")
	capacityStr := os.Getenv("CAPACITY")
	eviction := os.Getenv("EVICTION")
	rf := os.Getenv("REPLICATION_FACTOR")
	rQ := os.Getenv("READ_QUORUM")
	readQuorum, err := strconv.Atoi(rQ)
	if err != nil {
		log.Fatal(err)
	}
	wQ := os.Getenv("READ_QUORUM")
	writeQuorum, err := strconv.Atoi(wQ)
	if err != nil {
		log.Fatal(err)
	}

	replicationFactor, err := strconv.Atoi(rf)
	capacity, err := strconv.Atoi(capacityStr)

	if err != nil {
		log.Fatal(err)
	}

	if port == "" {
		port = "1902"
	}

	var localCache cache.Cache

	if eviction == "LRU" {
		localCache = cache.NewLRUCache(capacity)
	} else {
		localCache = cache.NewLFUStore(capacity)
	}

	walManager, walErr := wal.NewWAL("wal.log")
	defer func(walManager *wal.Manager) {
		err := walManager.Close()
		if err != nil {
			log.Println(err.Error())
		}
	}(walManager)

	if walErr != nil {
		log.Fatal(walErr)
	}

	recoverErr := wal.Recover("wal.log", localCache)
	if recoverErr != nil {
		capacity = 100
	}

	nodes := []cluster.Node{
		{
			ID:          "node1",
			HTTPAddress: "localhost:1902",
			GRPCAddress: "localhost:50051",
		},
		{
			ID:          "node2",
			HTTPAddress: "localhost:1903",
			GRPCAddress: "localhost:50052",
		},
		{
			ID:          "node3",
			HTTPAddress: "localhost:1904",
			GRPCAddress: "localhost:50053",
		},
	}

	grpcPort := os.Getenv("GRPC_PORT")
	if grpcPort == "" {
		log.Fatal("GRPC_PORT is required")
	}
	self := cluster.Node{
		ID:          os.Getenv("NODE_ID"),
		HTTPAddress: "localhost:" + port,
		GRPCAddress: "localhost:" + grpcPort,
	}

	heliosCluster := cluster.NewCluster(
		self,
		nodes,
		localCache,
		replicationFactor,
		readQuorum,
		writeQuorum,
	)
	heliosCluster.StartFailureDetection()
	heliosCluster.StartHintedHandoff()
	heliosCluster.StartAntiEntropy()
	heliosCluster.StartGossip()
	handler := server.NewHandler(
		heliosCluster,
		walManager,
	)

	localCache.StartCleanUp(5 * time.Second)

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
		fmt.Printf("Helios started running on http://localhost:%v\n", port)

		err := helios.ListenAndServe()

		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}

	}()

	grpcServer := grpc.NewServer()

	pb.RegisterHeliosServiceServer(
		grpcServer,
		cluster.NewGRPCServer(localCache, heliosCluster),
	)

	listener, grpcErr := net.Listen(
		"tcp",
		":"+grpcPort,
	)

	if grpcErr != nil {
		log.Fatal(grpcErr)
	}

	go func() {

		log.Printf(
			"gRPC server running on :%s\n",
			grpcPort,
		)

		if err := grpcServer.Serve(listener); err != nil {
			log.Fatal(err)
		}

	}()

	quit := make(chan os.Signal, 1)

	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)

	<-quit

	log.Println("Shutting down server...")

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)

	defer cancel()

	heliosCluster.Close()
	grpcServer.GracefulStop()

	errorShutdown := helios.Shutdown(ctx)

	if errorShutdown != nil {
		log.Fatal(errorShutdown)
	}

	log.Println("Helios exited properly")
}

//http://localhost:1902/get?key=sidharth
