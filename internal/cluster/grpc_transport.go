package cluster

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/psidh/helios/internal/cache"
	pb "github.com/psidh/helios/internal/cluster/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type GRPCTransport struct {
	mu         sync.RWMutex
	connection map[string]*grpc.ClientConn
}

func (g *GRPCTransport) RemoveConnection(
	nodeID string,
) {

	g.mu.Lock()
	defer g.mu.Unlock()

	if conn, ok := g.connection[nodeID]; ok {
		_ = conn.Close()

		delete(
			g.connection,
			nodeID,
		)
	}
}

func (g *GRPCTransport) AddConnection(node Node) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	conn, err := grpc.NewClient(
		node.GRPCAddress,
		grpc.WithTransportCredentials(
			insecure.NewCredentials()),
	)

	if err != nil {
		return err
	}

	g.connection[node.ID] = conn
	return nil
}

func NewGRPCTransport(nodes []Node) *GRPCTransport {
	conns := make(map[string]*grpc.ClientConn)

	for _, node := range nodes {
		conn, err := grpc.NewClient(
			node.GRPCAddress,
			grpc.WithTransportCredentials(
				insecure.NewCredentials()),
		)

		if err != nil {
			log.Fatal(err.Error())
		}

		conns[node.ID] = conn
	}

	return &GRPCTransport{connection: conns}
}

func (g *GRPCTransport) Put(
	node Node,
	key string,
	value string,
	ttl int64,
) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	conn := g.connection[node.ID]

	client := pb.NewHeliosServiceClient(conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)

	defer cancel()

	_, err := client.Put(
		ctx,
		&pb.PutRequest{
			Key:   key,
			Value: value,
			Ttl:   ttl,
		},
	)

	return err
}

func (g *GRPCTransport) Get(
	node Node,
	key string,
) (string, bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	conn := g.connection[node.ID]

	client := pb.NewHeliosServiceClient(conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)

	defer cancel()

	resp, err := client.Get(
		ctx,
		&pb.GetRequest{
			Key: key,
		},
	)

	if err != nil {
		return "", false, err
	}

	return resp.Value, resp.Found, nil
}

func (g *GRPCTransport) Delete(
	node Node,
	key string,
) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	conn := g.connection[node.ID]

	client := pb.NewHeliosServiceClient(conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)

	defer cancel()

	_, err := client.Delete(
		ctx,
		&pb.DeleteRequest{
			Key: key,
		},
	)

	return err
}

func (g *GRPCTransport) GRPCConnectionsClose() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, conn := range g.connection {
		_ = conn.Close()
	}
}

func (g *GRPCTransport) StreamKeys(node Node, items []cache.Item) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	conn := g.connection[node.ID]
	client := pb.NewHeliosServiceClient(conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)

	defer cancel()

	stream, err := client.StreamKeys(ctx)

	if err != nil {
		return false
	}

	for _, item := range items {

		err := stream.Send(
			&pb.MigrationRequest{
				Key:       item.Key,
				Value:     item.Value,
				ExpiresAt: item.ExpiresAt,
				Freq:      int64(item.Freq),
			},
		)

		if err != nil {
			return false
		}
	}
	resp, err := stream.CloseAndRecv()

	if err != nil {
		return false
	}

	return resp.Success
}
