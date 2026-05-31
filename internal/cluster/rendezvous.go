package cluster

import (
	"hash/fnv"
)

type Rendezvous struct {
	nodes []Node
}

func NewRendezvous(nodes []Node) *Rendezvous {
	return &Rendezvous{
		nodes: nodes,
	}
}

func (r *Rendezvous) GetOwner(key string) Node {

	var winner Node
	var highest uint64

	for i, node := range r.nodes {

		score := hash(key + node.ID)

		if i == 0 || score > highest {
			highest = score
			winner = node
		}
	}

	return winner
}

func hash(s string) uint64 {

	h := fnv.New64a()
	_, err := h.Write([]byte(s))
	if err != nil {
		return 0
	}

	return h.Sum64()
}
