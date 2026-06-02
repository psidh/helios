package cluster

import (
  "context"
  "io"

  "github.com/psidh/helios/internal/cache"
  pb "github.com/psidh/helios/internal/cluster/proto"
)

type HeliosGRPCServer struct {
  pb.UnimplementedHeliosServiceServer
  cache cache.Cache
}

func NewGRPCServer(c cache.Cache) *HeliosGRPCServer {
  return &HeliosGRPCServer{
    cache: c,
  }
}

func (s *HeliosGRPCServer) Put(
  _ context.Context,
  req *pb.PutRequest,
) (*pb.PutResponse, error) {

  s.cache.Put(
    req.Key,
    req.Value,
    req.Ttl,
  )

  return &pb.PutResponse{}, nil
}

func (s *HeliosGRPCServer) Get(
  _ context.Context,
  req *pb.GetRequest,
) (*pb.GetResponse, error) {

  value, found := s.cache.Get(req.Key)

  return &pb.GetResponse{
    Value: value,
    Found: found,
  }, nil
}

func (s *HeliosGRPCServer) Delete(
  _ context.Context,
  req *pb.DeleteRequest,
) (*pb.DeleteResponse, error) {

  s.cache.Delete(req.Key)

  return &pb.DeleteResponse{}, nil
}

func (s *HeliosGRPCServer) StreamKeys(
  stream pb.HeliosService_StreamKeysServer,
) error {

  for {

    req, err := stream.Recv()

    if err == io.EOF {
      return stream.SendAndClose(
        &pb.MigrationResponse{
          Success: true,
        },
      )
    }

    if err != nil {
      return err
    }
    item := cache.Item{
      Key:       req.Key,
      Value:     req.Value,
      ExpiresAt: req.ExpiresAt,
      Freq:      int(req.Freq),
    }
    s.cache.Restore(item)
  }
}
