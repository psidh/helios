package cluster

import (
	"crypto/sha256"
	"encoding/hex"
	"log"
	"sort"
	"strconv"
	"time"

	"github.com/psidh/helios/internal/cache"
)

func (c *Cluster) StartAntiEntropy() {
	go func() {
		ticker := time.NewTicker(30 * time.Second)

		defer ticker.Stop()

		for range ticker.C {
			c.merkleTreeReconcile()
		}
	}()
}

func (c *Cluster) merkleTreeReconcile() {
	localSnapshot := c.cache.Snapshot()

	localTree :=
		BuildMerkleTree(
			localSnapshot,
		)
	for _, node := range c.ring.Nodes() {

		if node.ID == c.self.ID {
			continue
		}

		if node.State == Dead {
			continue
		}
		remoteSnapshot, err :=
			c.transport.GetSnapshot(node)
		if err != nil {
			continue
		}
		remoteTree :=
			BuildMerkleTree(
				remoteSnapshot,
			)
		changedKeys :=
			CompareTrees(
				localTree,
				remoteTree,
			)
		c.repair(node, changedKeys)
	}
}

func (c *Cluster) repair(
	owner Node,
	changedKeys []string,
) {

	for _, key := range changedKeys {

		localItem, found :=
			c.cache.GetItem(key)

		if !found {
			continue
		}
		remoteItem, found, err :=
			c.transport.GetItem(
				owner,
				key,
			)

		if err != nil {
			log.Println(err)
			continue
		}

		if !found {
			err := c.transport.Put(
				owner,
				*localItem,
			)
			if err != nil {
				log.Println(err)
			}
			continue
		}

		switch cache.Compare(
			localItem.VectorClock,
			remoteItem.VectorClock,
		) {

		case cache.Newer:

			err := c.transport.Put(
				owner,
				*localItem,
			)

			if err != nil {
				log.Println(err)
			}

		case cache.Older:

			c.cache.Restore(
				remoteItem,
			)

		case cache.Conflict:
			winner := ResolveConflict(*localItem, remoteItem)

			if winner.Key == localItem.Key && remoteItem.Key == winner.Key {
				_ = c.transport.Put(owner, *localItem)
			} else {
				c.cache.Restore(remoteItem)
			}
		}
	}
}

func HashItem(
	item cache.Item,
) string {
	keys := make(
		[]string,
		0,
		len(item.VectorClock),
	)

	for node := range item.VectorClock {
		keys = append(
			keys,
			node,
		)
	}

	sort.Strings(keys)

	data :=
		item.Key +
			item.Value +
			strconv.FormatInt(
				item.ExpiresAt,
				10,
			)

	for _, node := range keys {
		data += node
		data += strconv.FormatUint(
			item.VectorClock[node],
			10,
		)
	}

	sum := sha256.Sum256([]byte(data))

	return hex.EncodeToString(sum[:])
}

func BuildMerkleTree(
	items []cache.Item,
) *MerkleNode {

	sort.Slice(items, func(i, j int) bool {
		return items[i].Key < items[j].Key
	})

	leaves := make(
		[]*MerkleNode,
		0,
	)

	for _, item := range items {
		leaves = append(
			leaves,
			&MerkleNode{
				Hash: HashItem(item),
				Key:  item.Key,
			},
		)
	}
	if len(items) == 0 {
		return nil
	}
	nodes := leaves

	for len(nodes) > 1 {

		nextLevel := make([]*MerkleNode, 0)

		for i := 0; i < len(nodes); i += 2 {

			left := nodes[i]
			right := left
			if i+1 < len(nodes) {
				right = nodes[i+1]
			}

			parent := &MerkleNode{
				Hash:  Hash(left.Hash + right.Hash),
				Left:  left,
				Right: right,
			}
			nextLevel = append(
				nextLevel,
				parent,
			)
		}
		nodes = nextLevel
	}
	return nodes[0]
}

func Hash(
	data string,
) string {

	sum := sha256.Sum256(
		[]byte(data),
	)

	return hex.EncodeToString(
		sum[:],
	)
}

func CompareTrees(
	local *MerkleNode,
	remote *MerkleNode,
) []string {
	// same root
	if local == nil && remote == nil {
		return nil
	}

	if local == nil {
		return collectKeys(remote)
	}

	if remote == nil {
		return collectKeys(local)
	}

	if local.Hash == remote.Hash {
		return nil
	}

	if local.Left == nil && local.Right == nil {
		return []string{local.Key}
	}

	left := CompareTrees(local.Left, remote.Left)
	right := CompareTrees(local.Right, remote.Right)
	left = append(left, right...)
	return left
}

func collectKeys(node *MerkleNode) []string {
	if node == nil {
		return nil

	}
	if node.Left == nil && node.Right == nil {
		return []string{node.Key}
	}

	keys := collectKeys(node.Left)
	keys = append(
		keys,
		collectKeys(
			node.Right,
		)...,
	)
	return keys
}
func ResolveConflict(
	a cache.Item,
	b cache.Item,
) cache.Item {

	hashA := HashItem(a)
	hashB := HashItem(b)

	if hashA > hashB {
		return a
	}

	return b
}
