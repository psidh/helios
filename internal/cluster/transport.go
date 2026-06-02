package cluster

import "github.com/psidh/helios/internal/cache"

type Transport interface {
	Put(node Node, item cache.Item) error
	Get(node Node, key string) (string, bool, error)
	Delete(node Node, key string) error
	StreamKeys(node Node, item []cache.Item) bool
	AddConnection(node Node) error
	RemoveConnection(nodeID string)
	GetItem(node Node, key string) (cache.Item, bool, error)
	Ping(node Node) error
	GetSnapshot(node Node) ([]cache.Item, error)
	Gossip(node Node, entries []MembershipEntry) error
}
