package cluster

import (
  "context"
  "io"

  "github.com/psidh/helios/internal/cache"
  pb "github.com/psidh/helios/internal/cluster/proto"
)

type HeliosGRPCServer struct {
  pb.UnimplementedHeliosServiceServer
  cache   cache.Cache
  cluster *Cluster
}

func NewGRPCServer(c cache.Cache, cluster *Cluster) *HeliosGRPCServer {
  return &HeliosGRPCServer{
    cache:   c,
    cluster: cluster,
  }
}

func (s *HeliosGRPCServer) Put(
  _ context.Context,
  req *pb.PutRequest,
) (*pb.PutResponse, error) {

  vc := make(
    map[string]uint64,
  )

  for _, entry := range req.VectorClock {
    vc[entry.NodeId] = entry.Counter
  }

  item := cache.Item{
    Key:         req.Key,
    Value:       req.Value,
    ExpiresAt:   req.Ttl,
    VectorClock: vc,
  }

  s.cache.Restore(item)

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

func (s *HeliosGRPCServer) GetItem(
  ctx context.Context,
  req *pb.GetRequest,
) (*pb.GetItemResponse, error) {

  item, found := s.cache.GetItem(
    req.Key,
  )

  if !found {
    return &pb.GetItemResponse{
      Found: false,
    }, nil
  }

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

  return &pb.GetItemResponse{
    Key:         item.Key,
    Value:       item.Value,
    Found:       true,
    ExpiresAt:   item.ExpiresAt,
    Freq:        int64(item.Freq),
    VectorClock: entries,
  }, nil
}

func (s *HeliosGRPCServer) Ping(
  ctx context.Context,
  req *pb.PingRequest,
) (*pb.PingResponse, error) {

  return &pb.PingResponse{}, nil
}

func (s *HeliosGRPCServer) GetSnapshot(
  ctx context.Context,
  req *pb.GetSnapshotRequest,
) (*pb.GetSnapshotResponse, error) {

  items := s.cache.Snapshot()

  response := make([]*pb.Item, 0)

  for _, item := range items {
    vc := make([]*pb.VectorClockEntry, 0)

    for nodeID, counter := range item.VectorClock {
      vc = append(vc,
        &pb.VectorClockEntry{
          NodeId:  nodeID,
          Counter: counter,
        })
    }
    respItem := &pb.Item{
      Key:         item.Key,
      Value:       item.Value,
      ExpiresAt:   item.ExpiresAt,
      Freq:        int64(item.Freq),
      VectorClock: vc,
    }
    response = append(response, respItem)
  }

  return &pb.GetSnapshotResponse{Items: response}, nil
}

func (s *HeliosGRPCServer) Gossip(
  ctx context.Context,
  req *pb.GossipRequest,
) (*pb.GossipResponse, error) {

  entries := make(
    []MembershipEntry,
    0,
    len(req.Entries),
  )

  for _, entry := range req.Entries {

    entries = append(
      entries,
      MembershipEntry{
        Node: Node{
          ID:          entry.NodeId,
          GRPCAddress: entry.GrpcAddress,
          State: NodeState(
            entry.State,
          ),
        },
        Version: entry.Version,
      },
    )
  }

  s.cluster.MergeMembership(
    entries,
  )

  return &pb.GossipResponse{}, nil
}
