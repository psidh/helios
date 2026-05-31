package cluster

type Transport interface {
	Put(node Node, key, value string, ttl int64) error
	Get(node Node, key string) (string, bool, error)
	Delete(node Node, key string) error
}
