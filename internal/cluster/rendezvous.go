package cluster

import (
	"hash/fnv"
	"sort"
)

type Rendezvous struct {
	nodes []Node
}

type NodeScore struct {
	node  Node
	score uint64
}

func NewRendezvous(nodes []Node) *Rendezvous {
	return &Rendezvous{
		nodes: nodes,
	}
}

// returns top K owners (TopK as we are trying to implement replication)

func (r *Rendezvous) GetTopK(key string, k int) []Node {

	if k <= 0 {
		return nil
	}
	scores := make([]NodeScore, 0, len(r.nodes))

	for _, node := range r.nodes {
		scores = append(scores,
			NodeScore{
				node:  node,
				score: hash(key + node.ID),
			},
		)
	}

	sort.Slice(
		scores,
		func(i, j int) bool {
			return scores[i].score > scores[j].score
		},
	)
	if k > len(scores) {
		k = len(scores)
	}

	winners := make([]Node, 0, k)

	for i := 0; i < k; i++ {
		winners = append(winners,
			scores[i].node,
		)
	}
	return winners
}

func hash(s string) uint64 {

	h := fnv.New64a()
	_, err := h.Write([]byte(s))
	if err != nil {
		return 0
	}

	return h.Sum64()
}

func (r *Rendezvous) AddNode(node Node) {
	r.nodes = append(r.nodes, node)
}
func (r *Rendezvous) RemoveNode(nodeID string) {
	filtered := make([]Node, 0, len(r.nodes))

	for _, node := range r.nodes {
		if nodeID == node.ID {
			continue
		}
		filtered = append(filtered, node)
	}
	r.nodes = filtered
}

func (r *Rendezvous) Nodes() []Node {
	return r.nodes
}
