<p align="center"><img src="https://raw.githubusercontent.com/braid-services/.github/main/braid.svg" alt="" width="100%"></p>

# entity

[![CI](https://github.com/braid-services/entity/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/entity/actions/workflows/ci.yml)

One [braid.services/proc](https://github.com/braid-services/proc) process
per key, somewhere in the cluster: a cart, a room, a device. The first
message for a key starts its process, a quiet one ends, and when a node
comes, goes or crashes, its keys move to the others. Callers name the key,
never the node.

Akka calls this Cluster Sharding.

```go
carts, err := entity.Start(node, entity.Config[*cartv1.Add]{
	Name:    "cart",
	Cluster: cluster,
	New: func(e entity.Entity) func(*proc.Process[*cartv1.Add]) error {
		return actor.Run(&cart{key: e.Key, fence: e.Fence, db: db})
	},
})
…
cart, err := carts.Call[*cartv1.Cart](ctx, node, "cart-42", &cartv1.Add{Item: "apple"})
```

Not released yet. Go 1.27.1 or later, as for proc.

## Trying it

```sh
go run ./example/carts
```

It runs three nodes, each a process of the operating system, with 30 carts
on them. It kills one with `kill -9`, starts it again, and has another stop
in good order. One run printed:

```
30 carts:  a 13 #############  b  7 #######  c 10 ##########

cart-1 is on a: [apple pear]

kill -9 a
cart-1 is on c after 4.2s, once the lease of 4s ended: [apple pear plum]
30 carts:  a  0   b 14 ##############  c 16 ################

a starts again
30 carts:  a 10 ##########  b 10 ##########  c 10 ##########

cart-1 is on c, which is told to stop
c stopped in 24ms, and cart-1 was on a 81ms later: [apple pear plum fig]
30 carts:  a 15 ###############  b 15 ###############  c  0
```

## Setting it up

Three or five nodes vote for the coordinator, the one process that says
which node hosts what. [leader](https://github.com/braid-services/leader)
keeps one of it, and replicates what it keeps:

```go
cluster := leader.Cluster{Name: "carts", Voters: []string{"a", "b", "c"}}
_, err := leader.Start(node, entity.Coordinator(cluster, leader.File("entity.state")))
```

Every node that hosts or calls carts runs `entity.Start` with the same
`Name` and `Cluster`. One that sets `New` hosts its share, and one that does
not only calls. Hosts need not vote, and are listed nowhere: a node is one
from its first word to the coordinator. One coordinator serves every kind.

Nodes find each other as proc has them do, so any discovery will do: DNS,
etcd or a fixed list. Only the voters must keep their names and their files
from one start to the next.

Before a node stops, call `Kind.Stop`. Its keys then move at once, instead
of after a lease. If the node votes too, call it before
`Cluster.Resign`.

## What it promises

- **One process per key.** Two run at once only if a node was paused for
  longer than a quarter of the lease, as a virtual machine may be, or an
  entity did not end when told to.
- **A fence for those cases.** `Entity.Fence` grows each time a key moves.
  Have the database refuse a write whose fence is lower than the highest it
  has seen for the key. This does not depend on clocks.
- **At most one delivery.** Only a message that never left the node is sent
  again. One that an entity did not answer, because its key moved or its
  node crashed, fails with `proc.ErrNoProc` or a `*proc.LinkError`. The
  caller decides whether to repeat it.

## What it costs

- **State is yours.** An entity loads its state as it starts and saves it
  before it answers. A key that moves starts afresh from what was saved.
- **A crash is about one lease of silence** for the keys of that node: 10
  seconds unless `WithLease` says otherwise, and 2 at least. Calls wait for
  as long as their context allows.
- **A node that vanishes without a word** leaves the calls it had already
  taken waiting for their contexts to end. Set gRPC's keepalive in proc's
  `DialOptions` to have them fail sooner.
- **Without a majority of the voters** every node ends its entities within
  a lease, as none can tell whether another has taken over. A new
  coordinator of a cluster that still has a majority takes less than that,
  and the entities run on.
- **Keys move in shards**, 256 to a kind unless `WithShards` says otherwise.
  Nodes get equal shares of the shards, whatever the load of each key.

## Checking it

```sh
go test -race ./...
golangci-lint run ./...
buf lint && buf generate # after editing a .proto
spec/run.sh              # the model of the lease: see spec/README.md
```

The tests run clusters on a fake clock. Among them `TestChurn` crashes, cuts
off, stops and restarts nodes at random while others call, and fails if two
entities of a key ever overlap or an answered total is lost.
`ENTITY_SEEDS=200` runs more of it.

## Documentation

- [docs/DESIGN.md](docs/DESIGN.md): how it works, and why it is built this
  way.
- [spec/README.md](spec/README.md): the model of the lease, what it covers
  and what it does not.
- [proto/braid/entity/v1/entity.proto](proto/braid/entity/v1/entity.proto):
  the messages between hosts, callers and the coordinator.

## License

MIT: see [LICENSE](LICENSE).
