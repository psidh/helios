package cluster

import (
  "context"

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
