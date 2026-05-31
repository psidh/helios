package cluster

import (
	"context"
	"log"
	"time"

	pb "github.com/psidh/helios/internal/cluster/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type GRPCTransport struct {
	connection map[string]*grpc.ClientConn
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
	for _, conn := range g.connection {
		_ = conn.Close()
	}
}
