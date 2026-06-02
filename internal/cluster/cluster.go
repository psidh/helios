package cluster

import (
	"fmt"
	"log"
	"math/rand"
	"time"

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
	readQuorum        int
	writeQuorum       int
	hints             map[string][]Hint
	membership        map[string]MembershipEntry
}

type Node struct {
	ID            string
	HTTPAddress   string
	GRPCAddress   string
	State         NodeState
	LastHeartBeat time.Time
}

type MerkleNode struct {
	Hash  string
	Left  *MerkleNode
	Right *MerkleNode
	Key   string
}

type ReplicaResult struct {
	Node Node
	Item *cache.Item
}

type Hint struct {
	TargetNodeID string
	Item         cache.Item
}

type MembershipEntry struct {
	Node    Node
	Version uint64
}

func NewCluster(
	self Node,
	nodes []Node,
	cache cache.Cache,
	replicationFactor int,
	readQuorum int,
	writeQuorum int,
) *Cluster {

	return &Cluster{
		self:              self,
		ring:              NewRendezvous(nodes),
		cache:             cache,
		transport:         NewGRPCTransport(nodes),
		replicationFactor: replicationFactor,
		readQuorum:        readQuorum,
		writeQuorum:       writeQuorum,
	}
}

func (c *Cluster) Put(key string, value string, ttl int64) bool {

	item := cache.Item{
		Key:         key,
		Value:       value,
		ExpiresAt:   ttl,
		VectorClock: make(cache.VectorClock),
	}

	item.VectorClock.Increment(
		c.self.ID,
	)

	owners := c.ring.GetTopK(
		key,
		c.replicationFactor,
	)

	writes := 0

	for _, owner := range owners {
		if owner.State == Dead {
			c.storeHint(
				owner.ID,
				item,
			)
			continue
		}

		if owner.ID == c.self.ID {
			c.cache.Restore(item)
			writes++
			continue
		}

		if err := c.transport.Put(owner, item); err == nil {
			writes++
		} else {
			log.Println(err)
		}
	}
	return writes >= c.writeQuorum
}

func (c *Cluster) Get(key string) (string, bool) {

	owners := c.ring.GetTopK(
		key,
		c.replicationFactor,
	)

	if len(owners) == 0 {
		return "", false
	}

	results := make(
		[]ReplicaResult,
		0,
	)

	responses := 0

	for _, owner := range owners {
		if owner.State == Dead {
			continue
		}
		if owner.ID == c.self.ID {
			item, found := c.cache.GetItem(
				key,
			)

			if found {
				results = append(
					results,
					ReplicaResult{
						Node: owner,
						Item: item,
					},
				)
				responses++
				if responses >= c.readQuorum {
					break
				}
			}
			continue
		}
		item, found, err := c.transport.GetItem(
			owner,
			key,
		)
		if err == nil && found {
			results = append(
				results,
				ReplicaResult{
					Node: owner,
					Item: &item,
				},
			)
			responses++

			if responses >= c.readQuorum {
				break
			}
		}
	}

	if responses < c.readQuorum {
		return "", false
	}

	if len(results) == 0 {
		return "", false
	}

	staleReplicas := make(
		map[string]Node,
	)
	winner := results[0]
	for _, result := range results[1:] {

		switch cache.Compare(
			result.Item.VectorClock,
			winner.Item.VectorClock,
		) {

		case cache.Newer:
			staleReplicas[winner.Node.ID] =
				winner.Node
			winner = result

		case cache.Older:

			staleReplicas[result.Node.ID] =
				result.Node
		case cache.Conflict:
			resolved := ResolveConflict(
				*winner.Item,
				*result.Item,
			)
			if HashItem(resolved) ==
				HashItem(*winner.Item) {

				staleReplicas[result.Node.ID] =
					result.Node
			} else {

				staleReplicas[winner.Node.ID] =
					winner.Node
				winner = result
			}
		}
	}
	go func() {
		c.readRepair(winner, staleReplicas)
	}()

	return winner.Item.Value, true
}

func (c *Cluster) readRepair(winner ReplicaResult, staleReplicas map[string]Node) {

	for _, node := range staleReplicas {

		err := c.transport.Put(
			node,
			*winner.Item,
		)

		if err != nil {
			log.Println(err)
		}
	}
}

func (c *Cluster) Delete(
	key string,
) {

	owners := c.ring.GetTopK(key, c.replicationFactor)

	for _, owner := range owners {
		if owner.State == Dead {
			continue
		}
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
	node.State = Active

	entry := c.membership[node.ID]
	entry.Node = node
	entry.Version++

	c.membership[node.ID] = entry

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
	node.State = Leaving

	entry := c.membership[node.ID]
	entry.Node = node
	entry.Version++

	c.membership[node.ID] = entry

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

	node.State = Dead

	entry.Node = node
	entry.Version++

	c.membership[node.ID] = entry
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

func (c *Cluster) StartFailureDetection() {

	go func() {
		ticker := time.NewTicker(5 * time.Second)

		defer ticker.Stop()

		for range ticker.C {
			c.detectFailures()
		}
	}()

}

func (c *Cluster) detectFailures() {
	for i := range c.ring.nodes {
		node := &c.ring.nodes[i]

		if node.ID == c.self.ID {
			continue
		}

		err := c.transport.Ping(*node)

		if err != nil {
			node.State = Dead

			entry :=
				c.membership[node.ID]
			entry.Node = *node
			entry.Version++
			c.membership[node.ID] =
				entry
			log.Printf(
				"node %s marked dead",
				node.ID,
			)

			continue
		}
		node.State = Active
		node.LastHeartBeat = time.Now()
	}
}

func (c *Cluster) StartHintedHandoff() {

	go func() {

		ticker := time.NewTicker(
			10 * time.Second,
		)

		defer ticker.Stop()

		for range ticker.C {

			c.processHints()
		}
	}()
}

func (c *Cluster) processHints() {

	for nodeID, hints := range c.hints {
		node := c.findNode(nodeID)

		if node.State == Dead {
			continue
		}

		remaining := make(
			[]Hint,
			0,
		)
		for _, hint := range hints {
			err := c.transport.Put(
				node,
				hint.Item,
			)

			if err != nil {
				remaining = append(
					remaining,
					hint,
				)
				continue
			}
			log.Printf(
				"hint replayed for %s",
				node.ID,
			)
		}

		if len(remaining) == 0 {
			delete(
				c.hints,
				nodeID,
			)
		} else {
			c.hints[nodeID] =
				remaining
		}
	}
}

func (c *Cluster) storeHint(
	nodeID string,
	item cache.Item,
) {

	c.hints[nodeID] = append(
		c.hints[nodeID],
		Hint{
			TargetNodeID: nodeID,
			Item:         item,
		},
	)
}

func (c *Cluster) MergeMembership(
	incoming []MembershipEntry,
) {

	for _, entry := range incoming {

		local, ok := c.membership[entry.Node.ID]

		if !ok {
			c.membership[entry.Node.ID] = entry
			continue
		}

		if entry.Version >
			local.Version {

			c.membership[entry.Node.ID] = entry
		}
	}
}

func (c *Cluster) randomPeer() (Node, bool) {

	nodes := make(
		[]Node,
		0,
	)

	for _, node := range c.ring.Nodes() {
		if node.ID == c.self.ID {
			continue
		}

		if node.State != Active {
			continue
		}

		nodes = append(
			nodes,
			node,
		)
	}

	if len(nodes) == 0 {
		return Node{}, false
	}

	return nodes[rand.Intn(len(nodes))], true
}

func (c *Cluster) membershipSnapshot() []MembershipEntry {
	result := make(
		[]MembershipEntry,
		0,
		len(c.membership),
	)
	for _, entry := range c.membership {

		result = append(
			result,
			entry,
		)
	}
	return result
}

func (c *Cluster) StartGossip() {

	go func() {
		ticker := time.NewTicker(
			5 * time.Second,
		)
		defer ticker.Stop()

		for range ticker.C {

			peer, ok :=
				c.randomPeer()

			if !ok {
				continue
			}

			entries :=
				c.membershipSnapshot()

			err :=
				c.transport.Gossip(
					peer,
					entries,
				)

			if err != nil {
				log.Println(
					err,
				)
			}
		}
	}()
}
