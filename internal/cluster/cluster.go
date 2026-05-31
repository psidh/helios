package cluster

import (
	"fmt"

	"github.com/psidh/helios/internal/cache"
)

type Cluster struct {
	self      Node
	ring      *Rendezvous
	cache     cache.Cache
	transport Transport
}

type Node struct {
	ID          string
	HTTPAddress string
	GRPCAddress string
}

func NewCluster(
	self Node,
	nodes []Node,
	cache cache.Cache,
) *Cluster {

	return &Cluster{
		self:      self,
		ring:      NewRendezvous(nodes),
		cache:     cache,
		transport: NewGRPCTransport(nodes),
	}
}

func (c *Cluster) Put(
	key string,
	value string,
	ttl int64,
) {

	owner := c.ring.GetOwner(key)
	fmt.Println(
		"key:", key,
		"owner:", owner.ID,
		"self:", c.self.ID,
	)

	if owner.ID != c.self.ID {
		err := c.transport.Put(
			owner,
			key,
			value,
			ttl,
		)

		if err != nil {
			fmt.Println(err)
		}

		return
	}
	c.cache.Put(key, value, ttl)
}

func (c *Cluster) Get(
	key string,
) (string, bool) {

	owner := c.ring.GetOwner(key)
	fmt.Println(
		"key:", key,
		"owner:", owner.ID,
		"self:", c.self.ID,
	)

	if owner.ID != c.self.ID {

		value, found, err := c.transport.Get(
			owner,
			key,
		)

		if err != nil {
			fmt.Println(err)
			return "", false
		}

		return value, found
	}

	return c.cache.Get(key)
}

func (c *Cluster) Delete(
	key string,
) {

	owner := c.ring.GetOwner(key)
	fmt.Println(
		"key:", key,
		"owner:", owner.ID,
		"self:", c.self.ID,
	)

	if owner.ID != c.self.ID {

		err := c.transport.Delete(
			owner,
			key,
		)

		if err != nil {
			fmt.Println(err)
		}

		return
	}

	c.cache.Delete(key)
}

func (c *Cluster) Close() {

	if transport, ok := c.transport.(*GRPCTransport); ok {
		transport.GRPCConnectionsClose()
	}
}
