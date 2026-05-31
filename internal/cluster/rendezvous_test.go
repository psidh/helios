package cluster

import "testing"

func TestGetOwnerDeterministic(t *testing.T) {

	nodes := []Node{
		{ID: "node1"},
		{ID: "node2"},
		{ID: "node3"},
	}

	r := NewRendezvous(nodes)

	owner1 := r.GetOwner("user123")
	owner2 := r.GetOwner("user123")

	if owner1.ID != owner2.ID {
		t.Fatalf(
			"expected same owner, got %s and %s",
			owner1.ID,
			owner2.ID,
		)
	}
}

func TestGetOwnerReturnsValidNode(t *testing.T) {

	nodes := []Node{
		{ID: "node1"},
		{ID: "node2"},
		{ID: "node3"},
	}

	r := NewRendezvous(nodes)

	owner := r.GetOwner("user123")

	found := false

	for _, node := range nodes {
		if node.ID == owner.ID {
			found = true
			break
		}
	}

	if !found {
		t.Fatalf(
			"owner %s not present in node list",
			owner.ID,
		)
	}
}

func TestNodeAdditionCausesLimitedMovement(t *testing.T) {

	beforeNodes := []Node{
		{ID: "node1"},
		{ID: "node2"},
		{ID: "node3"},
	}

	afterNodes := []Node{
		{ID: "node1"},
		{ID: "node2"},
		{ID: "node3"},
		{ID: "node4"},
	}

	before := NewRendezvous(beforeNodes)
	after := NewRendezvous(afterNodes)

	moved := 0

	for i := 0; i < 1000; i++ {

		key := string(rune(i))

		if before.GetOwner(key).ID != after.GetOwner(key).ID {
			moved++
		}
	}

	if moved == 1000 {
		t.Fatalf(
			"all keys moved after adding node",
		)
	}
}
