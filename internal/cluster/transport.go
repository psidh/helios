package cluster

import "github.com/psidh/helios/internal/cache"

type Transport interface {
	Put(node Node, key, value string, ttl int64) error
	Get(node Node, key string) (string, bool, error)
	Delete(node Node, key string) error
	StreamKeys(node Node, item []cache.Item) bool
	AddConnection(node Node) error
	RemoveConnection(nodeID string)
}
