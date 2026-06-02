package cluster

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/psidh/helios/internal/cache"
)

type MockTransport struct {
	mu            sync.Mutex
	migrated      map[string][]cache.Item
	puts          []cache.Item
	hintPuts      []cache.Item
	putErr        map[string]error
	pingErr       map[string]error
	gossipEntries []MembershipEntry
}

func (m *MockTransport) GetSnapshot(node Node) (c []cache.Item, err error) {
	return nil, nil
}

func TestFailureDetectorMarksNodeActive(
	t *testing.T,
) {

	nodes := []Node{
		{
			ID: "node1",
		},
		{
			ID:    "node2",
			State: Dead,
		},
	}

	cluster := &Cluster{
		membership: make(map[string]MembershipEntry),
		self: Node{
			ID: "node1",
		},
		ring: NewRendezvous(nodes),
		transport: &MockTransport{
			pingErr: make(
				map[string]error,
			),
		},
	}

	cluster.detectFailures()

	for _, node := range cluster.ring.nodes {

		if node.ID == "node2" {

			if node.State != Active {

				t.Fatal(
					"expected node2 active",
				)
			}
		}
	}
}

func TestFailureDetectorMarksNodeDead(
	t *testing.T,
) {

	nodes := []Node{
		{
			ID: "node1",
		},
		{
			ID:    "node2",
			State: Active,
		},
	}

	cluster := &Cluster{

		self: Node{
			ID: "node1",
		},
		ring:  NewRendezvous(nodes),
		cache: nil,
		transport: &MockTransport{
			pingErr: map[string]error{
				"node2": errors.New(
					"unreachable",
				),
			},
		},
		replicationFactor: 0,
		readQuorum:        0,
		writeQuorum:       0,
		hints:             nil,
		membership:        make(map[string]MembershipEntry),
	}

	cluster.detectFailures()

	for _, node := range cluster.ring.nodes {

		if node.ID == "node2" {

			if node.State != Dead {

				t.Fatal(
					"expected node2 dead",
				)
			}
		}
	}
}

func TestFailureDetectorSkipsSelf(
	t *testing.T,
) {

	nodes := []Node{
		{
			ID:    "node1",
			State: Active,
		},
	}

	cluster := &Cluster{
		membership: make(map[string]MembershipEntry),
		self: Node{
			ID: "node1",
		},
		ring: NewRendezvous(nodes),
		transport: &MockTransport{
			pingErr: map[string]error{
				"node1": errors.New(
					"boom",
				),
			},
		},
	}

	cluster.detectFailures()

	if cluster.ring.nodes[0].State != Active {

		t.Fatal(
			"self should never be marked dead",
		)
	}
}

func (m *MockTransport) Ping(
	node Node,
) error {

	if err, ok := m.pingErr[node.ID]; ok {
		return err
	}

	return nil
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
	item cache.Item,
) error {

	if err, ok := m.putErr[node.ID]; ok {
		return err
	}

	m.puts = append(
		m.puts,
		item,
	)

	m.hintPuts = append(
		m.hintPuts,
		item,
	)

	return nil
}
func (m *MockTransport) GetItem(
	node Node,
	key string,
) (cache.Item, bool, error) {

	return cache.Item{}, false, nil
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
		readQuorum:        0,
		writeQuorum:       0,
		hints:             nil,
		membership:        make(map[string]MembershipEntry),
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
		membership:        make(map[string]MembershipEntry),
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
		membership:        make(map[string]MembershipEntry),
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

func TestPutReplicatesVectorClock(
	t *testing.T,
) {

	store := cache.NewLFUStore(100)

	transport := &MockTransport{
		migrated: make(
			map[string][]cache.Item,
		),
	}

	cluster := &Cluster{
		self: Node{
			ID: "node1",
		},
		ring: NewRendezvous(
			[]Node{
				{ID: "node1"},
				{ID: "node2"},
			},
		),
		cache:             store,
		transport:         transport,
		replicationFactor: 2,
		writeQuorum:       2,
		membership:        make(map[string]MembershipEntry),
	}

	cluster.Put(
		"user",
		"john",
		0,
	)

	if len(transport.puts) == 0 {
		t.Fatal(
			"expected replicated write",
		)
	}

	vc :=
		transport.puts[0].VectorClock

	if vc["node1"] != 1 {
		t.Fatal(
			"vector clock not replicated",
		)
	}
}

func TestPutUpdatesLocalVectorClock(
	t *testing.T,
) {

	store := cache.NewLFUStore(100)

	cluster := &Cluster{
		self: Node{
			ID: "node1",
		},
		ring: NewRendezvous(
			[]Node{
				{ID: "node1"},
			},
		),
		cache:             store,
		transport:         &MockTransport{},
		replicationFactor: 1,
		writeQuorum:       1,
		membership:        make(map[string]MembershipEntry),
	}

	cluster.Put(
		"user",
		"john",
		0,
	)

	item, found :=
		store.GetItem("user")

	if !found {
		t.Fatal("missing item")
	}

	if item.VectorClock["node1"] != 1 {
		t.Fatal(
			"expected node1 clock=1",
		)
	}
}

func TestWriteQuorumSuccess(
	t *testing.T,
) {

	store := cache.NewLFUStore(100)

	cluster := &Cluster{
		membership: make(map[string]MembershipEntry),
		self: Node{
			ID: "node1",
		},
		ring: NewRendezvous(
			[]Node{
				{ID: "node1"},
			},
		),
		cache: store,
		transport: &MockTransport{
			migrated: nil,
			puts:     nil,
		},
		replicationFactor: 1,
		writeQuorum:       1,
	}

	ok := cluster.Put(
		"k",
		"v",
		0,
	)

	if !ok {
		t.Fatal(
			"expected quorum success",
		)
	}
}

func TestVectorClockIncrement(
	t *testing.T,
) {

	item := cache.Item{
		Key:   "x",
		Value: "y",
		VectorClock: cache.VectorClock{
			"node1": 1,
		},
	}

	item.VectorClock.Increment(
		"node1",
	)

	if item.VectorClock["node1"] != 2 {
		t.Fatal(
			"expected increment",
		)
	}
}

func TestHintStoredForDeadNode(
	t *testing.T,
) {

	store := cache.NewLFUStore(100)

	cluster := &Cluster{
		membership: make(map[string]MembershipEntry),
		self: Node{
			ID: "node1",
		},
		ring: NewRendezvous(
			[]Node{
				{
					ID:    "node1",
					State: Active,
				},
				{
					ID:    "node2",
					State: Dead,
				},
			},
		),
		cache: store,
		transport: &MockTransport{
			migrated: make(
				map[string][]cache.Item,
			),
		},
		replicationFactor: 2,
		writeQuorum:       1,
		hints:             make(map[string][]Hint),
	}

	cluster.Put(
		"user",
		"john",
		0,
	)

	if len(cluster.hints["node2"]) != 1 {

		t.Fatal(
			"expected hint for node2",
		)
	}
}

func TestHintReplayRemovesHint(
	t *testing.T,
) {

	transport := &MockTransport{
		migrated: make(
			map[string][]cache.Item,
		),
	}

	item := cache.Item{
		Key:   "user",
		Value: "john",
	}

	cluster := &Cluster{
		membership: make(map[string]MembershipEntry),
		ring: NewRendezvous(
			[]Node{
				{
					ID:    "node2",
					State: Active,
				},
			},
		),
		transport: transport,
		hints: map[string][]Hint{
			"node2": {
				{
					TargetNodeID: "node2",
					Item:         item,
				},
			},
		},
	}

	cluster.processHints()

	if _, ok :=
		cluster.hints["node2"]; ok {

		t.Fatal(
			"expected hints removed",
		)
	}
}

func TestHintReplayFailureKeepsHint(
	t *testing.T,
) {

	transport := &MockTransport{
		putErr: map[string]error{
			"node2": errors.New(
				"unreachable",
			),
		},
	}

	item := cache.Item{
		Key:   "user",
		Value: "john",
	}

	cluster := &Cluster{
		membership: make(map[string]MembershipEntry),
		ring: NewRendezvous(
			[]Node{
				{
					ID:    "node2",
					State: Active,
				},
			},
		),
		transport: transport,
		hints: map[string][]Hint{
			"node2": {
				{
					TargetNodeID: "node2",
					Item:         item,
				},
			},
		},
	}

	cluster.processHints()

	if len(
		cluster.hints["node2"],
	) != 1 {

		t.Fatal(
			"expected hint retained",
		)
	}
}

func (m *MockTransport) Gossip(
	node Node,
	entries []MembershipEntry,
) error {

	m.mu.Lock()
	defer m.mu.Unlock()

	m.gossipEntries =
		append(
			m.gossipEntries,
			entries...,
		)

	return nil
}

func TestStartGossip(
	t *testing.T,
) {

	transport := &MockTransport{}

	cluster := &Cluster{
		self: Node{
			ID: "node1",
		},
		transport: transport,
		membership: map[string]MembershipEntry{
			"node1": {
				Node: Node{
					ID: "node1",
				},
				Version: 1,
			},
		},
		ring: NewRendezvous(
			[]Node{
				{
					ID:    "node1",
					State: Active,
				},
				{
					ID:    "node2",
					State: Active,
				},
			},
		),
	}

	cluster.StartGossip()

	time.Sleep(
		6 * time.Second,
	)

	transport.mu.Lock()

	count := len(
		transport.gossipEntries,
	)

	transport.mu.Unlock()

	if count == 0 {

		t.Fatal(
			"expected gossip entries",
		)
	}
}
