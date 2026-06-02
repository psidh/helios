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
	item cache.Item,
) error {

	g.mu.RLock()
	conn := g.connection[node.ID]
	g.mu.RUnlock()

	client := pb.NewHeliosServiceClient(conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)
	defer cancel()

	entries := make(
		[]*pb.VectorClockEntry,
		0,
	)

	for nodeID, counter := range item.VectorClock {

		entries = append(
			entries,
			&pb.VectorClockEntry{
				NodeId:  nodeID,
				Counter: counter,
			},
		)
	}

	_, err := client.Put(
		ctx,
		&pb.PutRequest{
			Key:         item.Key,
			Value:       item.Value,
			Ttl:         item.ExpiresAt,
			VectorClock: entries,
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

func (g *GRPCTransport) GetItem(node Node, key string) (cache.Item, bool, error) {
	g.mu.RLock()
	conn := g.connection[node.ID]
	g.mu.RUnlock()
	client := pb.NewHeliosServiceClient(conn) // client is us

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)

	defer cancel()

	resp, err := client.GetItem(ctx, &pb.GetRequest{Key: key})

	if err != nil {
		return cache.Item{}, false, err
	}

	vc := make(map[string]uint64)

	for _, entry := range resp.VectorClock {
		vc[entry.NodeId] = entry.Counter
	}

	item := cache.Item{
		Key:         resp.Key,
		Value:       resp.Value,
		ExpiresAt:   resp.ExpiresAt,
		Freq:        int(resp.Freq),
		VectorClock: vc,
	}

	return item, resp.Found, nil
}

func (g *GRPCTransport) Ping(
	node Node,
) error {

	conn := g.connection[node.ID]

	client := pb.NewHeliosServiceClient(conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)

	defer cancel()

	_, err := client.Ping(
		ctx,
		&pb.PingRequest{},
	)

	return err
}

func (g *GRPCTransport) GetSnapshot(node Node) ([]cache.Item, error) {
	g.mu.RLock()
	conn := g.connection[node.ID]
	g.mu.RUnlock()
	client := pb.NewHeliosServiceClient(conn) // client is us

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)

	defer cancel()

	resp, err := client.GetSnapshot(ctx, &pb.GetSnapshotRequest{})

	if err != nil {
		return []cache.Item{}, err
	}

	vc := make(map[string]uint64)
	items := make([]cache.Item, 0, len(resp.Items))
	for _, item := range resp.Items {
		for _, clock := range item.VectorClock {
			vc[clock.NodeId] = clock.Counter
		}

		items = append(items,
			cache.Item{
				Key:         item.Key,
				Value:       item.Value,
				ExpiresAt:   item.ExpiresAt,
				Freq:        int(item.Freq),
				VectorClock: vc,
			})
	}

	return items, nil
}

func (g *GRPCTransport) Gossip(node Node, entries []MembershipEntry) error {
	g.mu.RLock()
	conn := g.connection[node.ID]
	g.mu.RUnlock()
	client := pb.NewHeliosServiceClient(conn) // client is us

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)

	defer cancel()

	input := make(
		[]*pb.MembershipEntry,
		0,
		len(entries),
	)

	for _, entry := range entries {

		input = append(
			input,
			&pb.MembershipEntry{
				NodeId:      entry.Node.ID,
				GrpcAddress: entry.Node.GRPCAddress,
				Version:     entry.Version,
				State: int32(
					entry.Node.State,
				),
			},
		)
	}
	_, err := client.Gossip(
		ctx,
		&pb.GossipRequest{
			Entries: input,
		},
	)

	return err
}
