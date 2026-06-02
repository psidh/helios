package cluster

import (
	"fmt"
	"log"

	"github.com/psidh/helios/internal/cache"
)

type NodeState int

const (
	Joining = iota
	Active
	Leaving
	Dead
)

type Cluster struct {
	self              Node
	ring              *Rendezvous
	cache             cache.Cache
	transport         Transport
	replicationFactor int
}

type Node struct {
	ID          string
	HTTPAddress string
	GRPCAddress string
	State       NodeState
}

func NewCluster(
	self Node,
	nodes []Node,
	cache cache.Cache,
	replicationFactor int,
) *Cluster {

	return &Cluster{
		self:              self,
		ring:              NewRendezvous(nodes),
		cache:             cache,
		transport:         NewGRPCTransport(nodes),
		replicationFactor: replicationFactor,
	}
}

func (c *Cluster) Put(
	key string,
	value string,
	ttl int64,
) {

	owners := c.ring.GetTopK(key, c.replicationFactor)

	for _, owner := range owners {
		fmt.Println(
			"key:", key,
			"owner:", owner.ID,
			"self:", c.self.ID,
		)
		if owner.ID != c.self.ID {
			err := c.transport.Put(
				owner,
				key,
				value,
				ttl,
			)

			if err != nil {
				fmt.Println(err)
			}
			continue
		}
		c.cache.Put(key, value, ttl)
	}
}

func (c *Cluster) Get(
	key string,
) (string, bool) {

	owners := c.ring.GetTopK(key, c.replicationFactor)

	if len(owners) == 0 {
		return "", false
	}

	for _, owner := range owners {

		if owner.ID == c.self.ID {

			value, found := c.cache.Get(key)

			if found {
				return value, true
			}

			continue
		}

		value, found, err := c.transport.Get(
			owner,
			key,
		)

		if err == nil && found {
			return value, true
		}
	}

	return "", false
}

func (c *Cluster) Delete(
	key string,
) {

	owners := c.ring.GetTopK(key, c.replicationFactor)

	for _, owner := range owners {
		if owner.ID == c.self.ID {
			c.cache.Delete(key)
			continue
		}

		err := c.transport.Delete(
			owner,
			key,
		)

		if err != nil {
			fmt.Println(err)
		}
	}
}

func (c *Cluster) AddNode(node Node) {
	node.State = Joining
	err := c.transport.AddConnection(node)
	if err != nil {
		log.Println(err.Error())
	}
	oldRing := NewRendezvous(c.ring.Nodes())

	c.ring.AddNode(node)

	items := c.cache.Snapshot()

	migrationMap := make(
		map[string][]cache.Item,
	)

	for _, item := range items {

		oldOwners := oldRing.GetTopK(
			item.Key,
			c.replicationFactor,
		)

		newOwners := c.ring.GetTopK(
			item.Key,
			c.replicationFactor,
		)

		targets := newReplicaTargets(
			oldOwners,
			newOwners,
		)

		for _, target := range targets {

			migrationMap[target.ID] =
				append(
					migrationMap[target.ID],
					item,
				)
		}
	}

	for nodeID, items := range migrationMap {

		target := c.findNode(nodeID)

		resp := c.transport.StreamKeys(
			target,
			items,
		)

		if resp != true {
			log.Println("StreamKeys migration stopped at ", nodeID)
			fmt.Println(resp)
		}
	}
	node.State = Active
}

func (c *Cluster) RemoveNode(node Node) {
	items := c.cache.Snapshot()

	newRing := NewRendezvous(
		c.ring.Nodes(),
	)
	newRing.RemoveNode(node.ID)

	migrationMap := make(
		map[Node][]cache.Item,
	)

	for _, item := range items {

		oldOwners := c.ring.GetTopK(
			item.Key,
			c.replicationFactor,
		)

		if !containsNode(
			oldOwners,
			node.ID,
		) {
			continue
		}

		newOwners := newRing.GetTopK(
			item.Key,
			c.replicationFactor,
		)

		targets := newReplicaTargets(
			oldOwners,
			newOwners,
		)

		for _, target := range targets {

			migrationMap[target] =
				append(
					migrationMap[target],
					item,
				)
		}
	}

	for target, items := range migrationMap {

		ok := c.transport.StreamKeys(
			target,
			items,
		)

		if !ok {
			log.Printf(
				"migration failed for node %s",
				target.ID,
			)
			return
		}
	}

	c.ring.RemoveNode(node.ID)

	c.transport.RemoveConnection(
		node.ID,
	)
}

func (c *Cluster) Close() {

	if transport, ok := c.transport.(*GRPCTransport); ok {
		transport.GRPCConnectionsClose()
	}
}

func containsNode(
	owners []Node,
	nodeID string,
) bool {

	for _, owner := range owners {
		if owner.ID == nodeID {
			return true
		}
	}

	return false
}

func newReplicaTargets(
	oldOwners []Node,
	newOwners []Node,
) []Node {

	oldSet := make(map[string]struct{})

	for _, node := range oldOwners {
		oldSet[node.ID] = struct{}{}
	}

	targets := make([]Node, 0)

	for _, node := range newOwners {
		if _, exists := oldSet[node.ID]; !exists {
			targets = append(targets, node)
		}
	}

	return targets
}

func (c *Cluster) findNode(
	nodeID string,
) Node {

	for _, node := range c.ring.Nodes() {
		if node.ID == nodeID {
			return node
		}
	}
	return Node{}
}
