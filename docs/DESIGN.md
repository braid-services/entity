# Design

## The parts

| Process | Where | What it does |
|---|---|---|
| `entity.coordinator/<cluster>` | the leader of the voters | keeps which host has which shard |
| `entity.host/<kind>` | each node with `New` | renews its lease, and starts and ends the kind's entities |
| `entity.renewer` | beside each host | carries the renewals, one at a time |
| `entity.watcher/<kind>` | each node that ran `Start` | forgets the addresses of entities that ended |
| `<kind>/<key>` | the host of the key | the entity |

A key's FNV-1a hash, modulo the number of shards, is its shard. The
coordinator gives out shards, not keys, so what it keeps does not grow with
the keys.

## Calling

1. The caller's node looks the shard up in its copy of the table. Without
   one it asks the coordinator.
2. It asks the shard's host to `Open` the key. The host starts the entity if
   none runs, and answers with its PID.
3. The message goes straight to the entity. The PID is kept for half of
   `Idle`, or a lease if that is shorter, so later messages take this step
   only. It is forgotten as soon as the entity ends, or a call to it fails.

A host that does not have the shard says so, and the caller asks the
coordinator again. It goes on until its context ends, and then fails with
`ErrNoHost`. Once a message has left the node it is never sent again.

A node can vanish without a link breaking, as when its machine loses power.
proc learns of that only from gRPC's keepalive or a `Membership`, so nothing
here waits for it:

- An `Open`, and a question to the coordinator, is given up after 2 seconds.
- The question belongs to the node, not to the caller that needed it first.
  A caller with less time than that still leaves its answer to the next.
- A PID is kept no longer than a lease, by when the key has another host.

## The lease

A host has its shards for a lease, and renews it every fifth of one. One
entity per key rests on this: a host has ended its entities before the
coordinator gives their shard away.

- **The host counts from when it asked**, not from when the answer came, and
  uses three quarters of the lease. Then it tells its entities to end.
- **The coordinator counts from when it took the renewal**, which is later,
  and waits the whole lease before it frees the host's shards.
- **The last quarter** is for the entities to end in, for clocks that run at
  different rates, and for a coordinator that was replaced and does not know
  it. leader deposes one within two election timeouts, which is why a lease
  must be over eight times that timeout.

No node compares its clock with another's: each only measures how long
something took.

## Moving a shard

When hosts have shares more than one apart, the coordinator revokes a shard
of the fullest:

1. It grants the shard to its owner no more, and tells the owner to renew
   now.
2. The owner's next grant lacks the shard, so it tells the shard's entities
   to end.
3. While one still runs, its renewals say that it holds the shard.
4. The first renewal that does not frees the shard, which gets a new epoch
   and a new owner.

An entity that has not ended a lease after it was told to is left behind:
the host logs an error and lets the shard go. From then on only the fence
keeps the two apart.

## When the coordinator is replaced

leader starts a new one from the last checkpoint: who has which shard, the
epochs, and the longest lease that may be out. The new one takes no shard
from a host it has not heard from until that lease has passed.

A replaced coordinator may still answer for a moment. Its grants carry its
term, and two rules make them harmless:

- A host takes no grant of a term before the last it took.
- A coordinator believes that a host does not hold a shard only once the
  host has taken a grant of its term. Until then the host may still take
  one of the coordinator before.

The model found the need for both. Without them, a grant that was still on
its way could give a shard back to a host that had just said it was free.

Nothing is answered before a majority of the voters holds what changed. If
the checkpoint fails, the coordinator ends, as it leads no more.

## The fence

Every assignment of a shard takes the next epoch, and `Entity.Fence` is the
epoch the entity started under. Epochs start at the time of the first
coordinator, in milliseconds, so that a cluster whose voters lost their
files goes on above the fences already in the database, as long as fewer
shards moved than milliseconds passed.

Losing those files costs more than the epochs, though: a coordinator that
starts from nothing gives every shard away at once, while hosts may still
run entities by a lease it knows nothing of. For up to one lease only the
fence keeps them apart. `leader.Memory` loses them each time all voters
stop, so it is for tests.

## Why it is built so

- **On leader, not on etcd.** The guarantee needs a majority, and discovery
  such as DNS has none to offer. leader brings one with no other service to
  run.
- **On leases, not on membership.** That a node looks gone to one other does
  not mean it has ended its entities. A lease says so, even for a node
  nobody can reach.
- **A table, not a hash of the nodes.** Hashing keys onto the nodes each one
  sees needs no coordinator, but two nodes that see different clusters then
  run the same key twice.
- **The name.** "Sharding" says how it works, and suggests that it splits
  data, which it does not. The other modules are named for what one gets.
  Here that is an entity, as Akka calls it too.

## Left out

- Remembering entities: a key that moved starts at its next message, not at
  once.
- Handing state over from the old entity to the new.
- Shares by load or by zone. Every host counts the same.
- Holding back messages while a key moves. The caller waits instead, and
  those already in the old entity's mailbox fail with `proc.ErrNoProc`.
- Changing the number of shards of a kind that exists.
