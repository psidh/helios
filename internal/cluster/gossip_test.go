package cluster

import (
	"testing"
)

func TestMergeMembershipNewNode(
	t *testing.T,
) {

	cluster := &Cluster{
		membership: make(
			map[string]MembershipEntry,
		),
	}

	cluster.MergeMembership(
		[]MembershipEntry{
			{
				Node: Node{
					ID: "node1",
				},
				Version: 1,
			},
		},
	)

	if len(cluster.membership) != 1 {
		t.Fatal(
			"expected membership entry",
		)
	}
}

func TestMergeMembershipHigherVersionWins(
	t *testing.T,
) {

	cluster := &Cluster{
		membership: map[string]MembershipEntry{
			"node1": {
				Node: Node{
					ID:    "node1",
					State: Active,
				},
				Version: 1,
			},
		},
	}

	cluster.MergeMembership(
		[]MembershipEntry{
			{
				Node: Node{
					ID:    "node1",
					State: Dead,
				},
				Version: 2,
			},
		},
	)

	entry :=
		cluster.membership["node1"]

	if entry.Node.State != Dead {
		t.Fatal(
			"expected dead state",
		)
	}
}

func TestMergeMembershipLowerVersionIgnored(
	t *testing.T,
) {

	cluster := &Cluster{
		membership: map[string]MembershipEntry{
			"node1": {
				Node: Node{
					ID:    "node1",
					State: Dead,
				},
				Version: 5,
			},
		},
	}

	cluster.MergeMembership(
		[]MembershipEntry{
			{
				Node: Node{
					ID:    "node1",
					State: Active,
				},
				Version: 1,
			},
		},
	)

	entry :=
		cluster.membership["node1"]

	if entry.Node.State != Dead {
		t.Fatal(
			"lower version should be ignored",
		)
	}
}

func TestMergeMembershipSameVersionIgnored(
	t *testing.T,
) {

	cluster := &Cluster{
		membership: map[string]MembershipEntry{
			"node1": {
				Node: Node{
					ID:    "node1",
					State: Active,
				},
				Version: 3,
			},
		},
	}

	cluster.MergeMembership(
		[]MembershipEntry{
			{
				Node: Node{
					ID:    "node1",
					State: Dead,
				},
				Version: 3,
			},
		},
	)

	entry :=
		cluster.membership["node1"]

	if entry.Node.State != Active {
		t.Fatal(
			"same version should be ignored",
		)
	}
}

func TestMergeMembershipMultipleEntries(
	t *testing.T,
) {

	cluster := &Cluster{
		membership: make(
			map[string]MembershipEntry,
		),
	}

	cluster.MergeMembership(
		[]MembershipEntry{
			{
				Node: Node{
					ID: "node1",
				},
				Version: 1,
			},
			{
				Node: Node{
					ID: "node2",
				},
				Version: 1,
			},
			{
				Node: Node{
					ID: "node3",
				},
				Version: 1,
			},
		},
	)

	if len(cluster.membership) != 3 {
		t.Fatalf(
			"expected 3 entries got %d",
			len(cluster.membership),
		)
	}
}
