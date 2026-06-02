package cache

type VectorClock map[string]uint64

func (v *VectorClock) Increment(nodeID string) {
	(*v)[nodeID]++
}

func Compare(
	a VectorClock,
	b VectorClock,
) int {

	aLess := false
	aGreater := false

	nodes := make(
		map[string]struct{},
	)

	for node := range a {
		nodes[node] = struct{}{}
	}

	for node := range b {
		nodes[node] = struct{}{}
	}

	for node := range nodes {

		aVal := a[node]
		bVal := b[node]

		if aVal < bVal {
			aLess = true
		}

		if aVal > bVal {
			aGreater = true
		}
	}

	if !aLess && !aGreater {
		return Equal
	}

	if aLess && !aGreater {
		return Older
	}

	if !aLess && aGreater {
		return Newer
	}

	return Conflict
}

func Merge(
	a VectorClock,
	b VectorClock,
) VectorClock {

	merged := make(
		VectorClock,
	)

	for node, count := range a {
		merged[node] = count
	}

	for node, count := range b {

		if existing, ok := merged[node]; !ok || count > existing {
			merged[node] = count
		}
	}

	return merged
}
