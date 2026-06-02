package cache

import "testing"

func TestMerge(
	t *testing.T,
) {

	a := VectorClock{
		"node1": 3,
		"node2": 1,
	}

	b := VectorClock{
		"node1": 2,
		"node2": 4,
		"node3": 1,
	}

	merged := Merge(a, b)

	if merged["node1"] != 3 {
		t.Fatal()
	}

	if merged["node2"] != 4 {
		t.Fatal()
	}

	if merged["node3"] != 1 {
		t.Fatal()
	}
}

func TestCompareConflict(
	t *testing.T,
) {

	a := VectorClock{
		"node1": 2,
	}

	b := VectorClock{
		"node2": 1,
	}

	if Compare(a, b) != Conflict {
		t.Fatal("expected conflict")
	}
}

func TestCompareNewer(
	t *testing.T,
) {

	a := VectorClock{
		"node1": 5,
	}

	b := VectorClock{
		"node1": 2,
	}

	if Compare(a, b) != Newer {
		t.Fatal("expected newer")
	}
}

func TestCompareOlder(
	t *testing.T,
) {

	a := VectorClock{
		"node1": 1,
	}

	b := VectorClock{
		"node1": 2,
	}

	if Compare(a, b) != Older {
		t.Fatal("expected older")
	}
}

func TestCompareEqual(
	t *testing.T,
) {

	a := VectorClock{
		"node1": 1,
	}

	b := VectorClock{
		"node1": 1,
	}

	if Compare(a, b) != Equal {
		t.Fatal("expected equal")
	}
}
