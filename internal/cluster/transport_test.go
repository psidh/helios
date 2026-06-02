package cluster

import (
	"fmt"
	"testing"

	"github.com/psidh/helios/internal/cache"
)

type MockTransport struct {
	migrated map[string][]cache.Item
}

func (m *MockTransport) RemoveConnection(
	nodeID string,
) {
	delete(
		m.migrated,
		nodeID,
	)
}

func (m *MockTransport) Put(
	node Node,
	key string,
	value string,
	ttl int64,
) error {
	return nil
}

func (m *MockTransport) Get(
	node Node,
	key string,
) (string, bool, error) {
	return "", false, nil
}

func (m *MockTransport) Delete(
	node Node,
	key string,
) error {
	return nil
}

func (m *MockTransport) AddConnection(
	node Node,
) error {
	return nil
}

func (m *MockTransport) StreamKeys(
	node Node,
	items []cache.Item,
) bool {

	m.migrated[node.ID] =
		append(
			m.migrated[node.ID],
			items...,
		)

	return true
}

func TestNodeJoinMigratesKeys(
	t *testing.T,
) {

	store := cache.NewLFUStore(100)

	for i := 0; i < 1000; i++ {
		store.Put(
			fmt.Sprintf("key-%d", i),
			"value",
			0,
		)
	}

	nodes := []Node{
		{ID: "node1"},
		{ID: "node2"},
		{ID: "node3"},
	}

	transport := &MockTransport{
		migrated: make(
			map[string][]cache.Item,
		),
	}

	cluster := &Cluster{
		self:              Node{ID: "node1"},
		ring:              NewRendezvous(nodes),
		cache:             store,
		transport:         transport,
		replicationFactor: 2,
	}

	cluster.AddNode(
		Node{
			ID: "node4",
		},
	)

	migrated := transport.migrated["node4"]

	if len(migrated) == 0 {
		t.Fatalf(
			"expected keys to migrate to node4",
		)
	}
}

func TestNodeLeaveMigratesKeys(
	t *testing.T,
) {

	store := cache.NewLFUStore(100)

	for i := 0; i < 1000; i++ {
		store.Put(
			fmt.Sprintf("key-%d", i),
			"value",
			0,
		)
	}

	nodes := []Node{
		{ID: "node1"},
		{ID: "node2"},
		{ID: "node3"},
		{ID: "node4"},
	}

	transport := &MockTransport{
		migrated: make(
			map[string][]cache.Item,
		),
	}

	cluster := &Cluster{
		self: Node{
			ID: "node1",
		},
		ring:              NewRendezvous(nodes),
		cache:             store,
		transport:         transport,
		replicationFactor: 2,
	}

	cluster.RemoveNode(
		Node{
			ID: "node4",
		},
	)

	totalMigrated := 0

	for _, items := range transport.migrated {
		totalMigrated += len(items)
	}

	if totalMigrated == 0 {
		t.Fatalf(
			"expected keys to migrate after node leave",
		)
	}
}
func TestNewReplicaTargets(
	t *testing.T,
) {

	oldOwners := []Node{
		{ID: "node1"},
		{ID: "node2"},
	}

	newOwners := []Node{
		{ID: "node1"},
		{ID: "node3"},
	}

	targets := newReplicaTargets(
		oldOwners,
		newOwners,
	)

	if len(targets) != 1 {
		t.Fatalf(
			"expected 1 target, got %d",
			len(targets),
		)
	}

	if targets[0].ID != "node3" {
		t.Fatalf(
			"expected node3, got %s",
			targets[0].ID,
		)
	}
}

func TestContainsNode(
	t *testing.T,
) {

	nodes := []Node{
		{ID: "node1"},
		{ID: "node2"},
	}

	if !containsNode(
		nodes,
		"node1",
	) {
		t.Fatal(
			"expected node1 to exist",
		)
	}

	if containsNode(
		nodes,
		"node3",
	) {
		t.Fatal(
			"did not expect node3 to exist",
		)
	}
}

func TestNodeJoinActuallyMovesSubset(
	t *testing.T,
) {

	store := cache.NewLFUStore(1000)

	for i := 0; i < 1000; i++ {
		store.Put(
			fmt.Sprintf("key-%d", i),
			"value",
			0,
		)
	}

	nodes := []Node{
		{ID: "node1"},
		{ID: "node2"},
		{ID: "node3"},
	}

	transport := &MockTransport{
		migrated: make(
			map[string][]cache.Item,
		),
	}

	cluster := &Cluster{
		self:              Node{ID: "node1"},
		ring:              NewRendezvous(nodes),
		cache:             store,
		transport:         transport,
		replicationFactor: 1,
	}

	cluster.AddNode(
		Node{
			ID: "node4",
		},
	)

	migrated := len(
		transport.migrated["node4"],
	)

	if migrated == 0 {
		t.Fatal(
			"expected migration",
		)
	}

	if migrated >= 1000 {
		t.Fatal(
			"all keys migrated, rendezvous broken",
		)
	}
}
