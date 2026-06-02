package cluster

import (
	"testing"

	"github.com/psidh/helios/internal/cache"
)

func TestMerkleTreeOddNumberOfLeaves(
	t *testing.T,
) {

	items := []cache.Item{
		{
			Key:   "a",
			Value: "1",
		},
		{
			Key:   "b",
			Value: "2",
		},
		{
			Key:   "c",
			Value: "3",
		},
	}

	root := BuildMerkleTree(
		items,
	)

	if root == nil {
		t.Fatal(
			"expected root",
		)
	}

	if root.Hash == "" {
		t.Fatal(
			"expected root hash",
		)
	}
}

func TestMerkleTreeSameDataSameRoot(
	t *testing.T,
) {

	items1 := []cache.Item{
		{
			Key:   "a",
			Value: "1",
		},
		{
			Key:   "b",
			Value: "2",
		},
	}

	items2 := []cache.Item{
		{
			Key:   "a",
			Value: "1",
		},
		{
			Key:   "b",
			Value: "2",
		},
	}

	root1 := BuildMerkleTree(
		items1,
	)

	root2 := BuildMerkleTree(
		items2,
	)

	if root1.Hash != root2.Hash {
		t.Fatal(
			"expected identical roots",
		)
	}
}

func TestMerkleTreeDifferentDataDifferentRoot(
	t *testing.T,
) {

	items1 := []cache.Item{
		{
			Key:   "a",
			Value: "1",
		},
	}

	items2 := []cache.Item{
		{
			Key:   "a",
			Value: "999",
		},
	}

	root1 := BuildMerkleTree(
		items1,
	)

	root2 := BuildMerkleTree(
		items2,
	)

	if root1.Hash == root2.Hash {
		t.Fatal(
			"expected different roots",
		)
	}
}

func TestMerkleTreeEmpty(
	t *testing.T,
) {

	root := BuildMerkleTree(
		[]cache.Item{},
	)

	if root != nil {
		t.Fatal(
			"expected nil root",
		)
	}
}
func TestMerkleTreeDeterministicOrdering(
	t *testing.T,
) {

	items1 := []cache.Item{
		{
			Key:   "c",
			Value: "3",
		},
		{
			Key:   "a",
			Value: "1",
		},
		{
			Key:   "b",
			Value: "2",
		},
	}

	items2 := []cache.Item{
		{
			Key:   "a",
			Value: "1",
		},
		{
			Key:   "b",
			Value: "2",
		},
		{
			Key:   "c",
			Value: "3",
		},
	}

	root1 := BuildMerkleTree(
		items1,
	)

	root2 := BuildMerkleTree(
		items2,
	)

	if root1.Hash != root2.Hash {
		t.Fatal(
			"ordering should not affect root hash",
		)
	}
}

func TestHashItemChangesWithVectorClock(
	t *testing.T,
) {

	item1 := cache.Item{
		Key:   "user",
		Value: "john",
		VectorClock: cache.VectorClock{
			"node1": 1,
		},
	}

	item2 := cache.Item{
		Key:   "user",
		Value: "john",
		VectorClock: cache.VectorClock{
			"node1": 2,
		},
	}

	hash1 := HashItem(item1)
	hash2 := HashItem(item2)

	if hash1 == hash2 {
		t.Fatal(
			"expected different hashes",
		)
	}
}

func TestCompareTreesSameTree(
	t *testing.T,
) {

	items := []cache.Item{
		{
			Key:   "a",
			Value: "1",
		},
		{
			Key:   "b",
			Value: "2",
		},
	}

	tree1 := BuildMerkleTree(items)
	tree2 := BuildMerkleTree(items)

	diff := CompareTrees(
		tree1,
		tree2,
	)

	if len(diff) != 0 {
		t.Fatal(
			"expected no differences",
		)
	}
}

func TestCompareTreesOneKeyDifferent(
	t *testing.T,
) {

	items1 := []cache.Item{
		{
			Key:   "a",
			Value: "1",
		},
		{
			Key:   "b",
			Value: "2",
		},
	}

	items2 := []cache.Item{
		{
			Key:   "a",
			Value: "1",
		},
		{
			Key:   "b",
			Value: "999",
		},
	}

	tree1 := BuildMerkleTree(items1)
	tree2 := BuildMerkleTree(items2)

	diff := CompareTrees(
		tree1,
		tree2,
	)

	if len(diff) != 1 {
		t.Fatalf(
			"expected 1 key, got %d",
			len(diff),
		)
	}

	if diff[0] != "b" {
		t.Fatalf(
			"expected b, got %s",
			diff[0],
		)
	}
}

func TestCompareTreesMissingSubtree(
	t *testing.T,
) {

	tree1 := BuildMerkleTree(
		[]cache.Item{
			{
				Key:   "a",
				Value: "1",
			},
			{
				Key:   "b",
				Value: "2",
			},
		},
	)

	var tree2 *MerkleNode

	diff := CompareTrees(
		tree1,
		tree2,
	)

	if len(diff) != 2 {
		t.Fatalf(
			"expected 2 keys, got %d",
			len(diff),
		)
	}
}

func TestResolveConflictDeterministic(
	t *testing.T,
) {

	a := cache.Item{
		Key:   "user",
		Value: "john",
		VectorClock: cache.VectorClock{
			"node1": 1,
		},
	}

	b := cache.Item{
		Key:   "user",
		Value: "jane",
		VectorClock: cache.VectorClock{
			"node2": 1,
		},
	}

	winner1 := ResolveConflict(
		a,
		b,
	)

	winner2 := ResolveConflict(
		a,
		b,
	)

	if HashItem(winner1) !=
		HashItem(winner2) {

		t.Fatal(
			"resolution not deterministic",
		)
	}
}

func TestResolveConflictReturnsOneVersion(
	t *testing.T,
) {

	a := cache.Item{
		Key:   "user",
		Value: "john",
		VectorClock: cache.VectorClock{
			"node1": 1,
		},
	}

	b := cache.Item{
		Key:   "user",
		Value: "jane",
		VectorClock: cache.VectorClock{
			"node2": 1,
		},
	}

	winner := ResolveConflict(
		a,
		b,
	)

	hashWinner :=
		HashItem(winner)

	hashA :=
		HashItem(a)

	hashB :=
		HashItem(b)

	if hashWinner != hashA &&
		hashWinner != hashB {

		t.Fatal(
			"winner must be one of inputs",
		)
	}
}

func TestResolveConflictDifferentInputs(
	t *testing.T,
) {

	a := cache.Item{
		Key:   "a",
		Value: "1",
		VectorClock: cache.VectorClock{
			"node1": 1,
		},
	}

	b := cache.Item{
		Key:   "a",
		Value: "2",
		VectorClock: cache.VectorClock{
			"node2": 1,
		},
	}

	winner := ResolveConflict(
		a,
		b,
	)

	if winner.Value == "" {
		t.Fatal(
			"expected winner",
		)
	}
}

func TestConflictVectorClocks(
	t *testing.T,
) {

	a := cache.VectorClock{
		"node1": 1,
	}

	b := cache.VectorClock{
		"node2": 1,
	}

	result := cache.Compare(
		a,
		b,
	)

	if result != cache.Conflict {
		t.Fatal(
			"expected conflict",
		)
	}
}
