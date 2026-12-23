// Package entity runs one process per key, wherever in the cluster there
// is room for it: a cart, a room, a device, each a braid.services/proc
// process that is started by the first message for its key, and ends once
// nobody has sent it anything for a while.
//
// A Coordinator, which braid.services/leader keeps one of, says which node
// hosts which keys. Every node that is to host or call a kind of entity
// starts it:
//
//	carts, err := entity.Start(node, entity.Config[*cartv1.Command]{
//		Name:    "carts",
//		Cluster: cluster,
//		New: func(e entity.Entity) func(*proc.Process[*cartv1.Command]) error {
//			return actor.Run(&Cart{key: e.Key, fence: e.Fence, db: db})
//		},
//	})
//	…
//	cart, err := carts.Call[*cartv1.Cart](ctx, node, "cart-42", &cartv1.Command{Add: "apple"})
//
// Keys are spread over the nodes that have New set, by shards: a key's hash
// says its shard, and the coordinator gives each shard to one node. As nodes
// come and go, shards move, and an entity whose shard moved ends and starts
// anew on its next node. Its state is its own to save and to load: entity
// keeps none.
//
// One entity of a key runs at a time. A node cut off from the coordinator
// ends its entities before the coordinator gives their keys away, as far as
// clocks and the entities themselves allow: Entity.Fence tells the two
// apart where they do not.
package entity
