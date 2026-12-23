package main

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/actor"
	"braid.services/entity"
	"braid.services/leader"
	"braid.services/proc"

	cartsv1 "braid.services/entity/example/carts/proto/carts/v1"
)

// cluster is the election of the coordinator, among the nodes that also
// host the carts.
var cluster = leader.Cluster{Name: "carts", Voters: []string{"a", "b", "c"}}

// database is where the carts are kept, on the node of the shop.
var database = proc.Named[proto.Message]("shop", "database")

// carts is a node's part in the carts: it hosts some if hosts is set, and
// can call them all.
func carts(n *proc.Node, hosts bool) (*entity.Kind[*cartsv1.Add], error) {
	cfg := entity.Config[*cartsv1.Add]{Name: "cart", Cluster: cluster, Idle: time.Minute}
	if hosts {
		cfg.New = func(e entity.Entity) func(*proc.Process[*cartsv1.Add]) error {
			return actor.Run(&cart{Entity: e, node: n.ID().Name})
		}
	}
	return entity.Start(n, cfg)
}

// cart is one cart: the only process that has it, so that it needs no lock
// and reads the database once.
type cart struct {
	actor.CallsOnly[*cartsv1.Add]
	entity.Entity
	node  string
	items []string
}

func (c *cart) Init(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	saved, err := database.Call[*cartsv1.Saved](ctx, proc.Self(ctx), &cartsv1.Load{Cart: c.Key, Fence: c.Fence})
	c.items = saved.GetItems()
	return err
}

func (c *cart) HandleCall(ctx context.Context, add *cartsv1.Add) (proto.Message, error) {
	if add.GetItem() != "" {
		items := append(slices.Clone(c.items), add.GetItem())
		if _, err := database.Call[*cartsv1.Saved](ctx, proc.Self(ctx), &cartsv1.Save{Cart: c.Key, Fence: c.Fence, Items: items}); err != nil {
			return nil, err
		}
		c.items = items
	}
	return &cartsv1.Cart{Items: slices.Clone(c.items), Node: c.node}, nil
}

var errFenced = errors.New("a later process has this cart")

// store is the database. It refuses a cart that another process has read
// since, by its fence, as a real one would in the WHERE of its UPDATE.
type store struct {
	actor.CallsOnly[proto.Message]
	items  map[string][]string
	fences map[string]uint64
}

func (s *store) HandleCall(_ context.Context, req proto.Message) (proto.Message, error) {
	r, ok := req.(interface {
		GetCart() string
		GetFence() uint64
	})
	if !ok {
		return nil, proc.ErrType
	}
	if r.GetFence() < s.fences[r.GetCart()] {
		return nil, errFenced
	}
	s.fences[r.GetCart()] = r.GetFence()
	if save, ok := req.(*cartsv1.Save); ok {
		s.items[save.GetCart()] = save.GetItems()
	}
	return &cartsv1.Saved{Items: s.items[r.GetCart()]}, nil
}

func newStore() *store {
	return &store{items: map[string][]string{}, fences: map[string]uint64{}}
}
