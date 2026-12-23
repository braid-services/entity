# A model of the lease

`lease.qnt` models, in [Quint](https://quint-lang.org) 0.35.0, how one shard
goes from host to host: the coordinator's table (`table.go`), the host's
side of the lease (`host.go`), the renewals and grants between them, and a
coordinator that is replaced while it still answers. TLC checks every state
within the bounds of each instance.

A change to `table.go`, or to how a host renews, lapses or takes a grant,
changes the model in the same commit.

## What is modelled

One shard stands for all, as none affects another, and one entity stands for
all those of the shard. Two hosts, or three when simulated.

| Action | Go |
|---|---|
| `Tick` | time passes, for every clock at once |
| `Ask(h, leaving, stale)` | `entityHost.renew`, or the last word in `Terminate`; `stale` is one that reaches the coordinator before |
| `GiveUp(h)` | the renewer's call timed out |
| `Take(h, g)` | `entityHost.renewed` |
| `Lapse(h)` | `HandleMessage` finds `until` passed |
| `Start(h)`, `End(h)` | an entity starts, or has ended |
| `Crash(h)` | the host process fails; its entity ends some time later |
| `Hear(h, i)` | `table.renew`, the checkpoint, and `table.grant` |
| `HearOld(h, i)` | the same, by a coordinator that was replaced |
| `Give(h)`, `Revoke`, `Expire` | `table.plan` and `table.tick` |
| `Replace` | leader starts another coordinator: `newTable` |
| `Lose(h)` | a renewal is lost |

Times are kept as what is left of them, so nothing bounds how long a run
is. The bounds are on how often the shard is given (`MAX_EPOCH`), how many
coordinators there are (`LEASES`), and the renewals on their way at once
(`MAX_FLIGHT`).

`give` lets the coordinator pick any host, where `plan` picks the one with
the fewest shards. So the model has every choice `plan` can make, and more.

## Properties

| Property | Says |
|---|---|
| `Exclusive` | no two hosts run an entity of the shard at once |
| `Fenced` | no two run one under the same epoch, and none under an epoch not yet given |
| `Safety` | both |

| Instance | What it is about | Must hold |
|---|---|---|
| `moves` | one coordinator, a shard given three times, two renewals on their way | `Safety` |
| `failover` | a coordinator replaced, with renewals to it still on their way | `Safety` |
| `shorter` | the lease made shorter as the coordinator is replaced | `Safety` |
| `paused` | hosts that do not act on their clocks in time | `Fenced` |
| `failoverDeep` | `failover`, and hosts find the one replaced for a moment longer | `Safety` |
| `shorterDeep` | `shorter`, and the coordinator replaced once more | `Safety` |
| `pausedDeep` | `paused`, and the shard given once more | `Fenced` |
| `wide` | three hosts, four coordinators, 20 epochs: simulated only | `Safety` |

`OVERLAP`, for which a replaced coordinator still takes renewals, must be
less than the quarter of a lease that a host leaves unused. At just a
quarter `Exclusive` breaks. That is why `WithLease` asks for more than eight
election timeouts: leader deposes a leader within two.

A property may hold because nothing reaches the states it is about, so TLC
must also find `Moved` (the second owner runs the entity), `MovedAfter` (it
does after the coordinator was replaced), and `OldAnswers` (an entity runs
on by a grant of the coordinator that was replaced).

## Variants

Each puts one bug back, and TLC must find the property broken. An instance
above with the same constants, or larger ones, holds without the bug.

| Instance | The bug | Breaks |
|---|---|---|
| `noGrace` | a new coordinator takes hosts it has not heard from for lost | `Exclusive` |
| `fromAnswer` | the lease counts from the answer, not from the asking | `Exclusive` |
| `wholeLease` | the host uses all of its lease | `Exclusive` |
| `forgetsRunning` | a renewal leaves out shards whose entities have yet to end | `Exclusive` |
| `releasesHeld` | a revoked shard is free at the next renewal, whatever it says | `Exclusive` |
| `lateAnswer` | an answer is taken after the host gave up on it | `Exclusive` |
| `outOfOrder` | a renewal is taken after a later one | `Exclusive` |
| `heedsAny` | a host takes a grant of an earlier term after one of a later | `Exclusive` |
| `believesAny` | a coordinator believes a host that has yet to take a grant of its term | `Exclusive` |
| `forgetsLease` | a new coordinator waits its own lease, not the longest that may be out | `Exclusive` |
| `sameEpoch` | a shard keeps its epoch as it moves | `Fenced` |

`heedsAny` and `believesAny` were in the code until TLC found them in
`failoverDeep` and `shorterDeep`, on 2026-12-23. No Go test had.

## What is not

- Clocks that run at different rates. The host's spare quarter of the lease
  covers them, and is not all used in the model.
- An entity that never ends: `leaveBehind` lets its shard go after a lease,
  and only `Fenced` holds then.
- The caller's side: routes, `Open` and the known addresses.
- How shares are evened out, and that a shard is ever given: the table's
  tests check both.
- leader itself: that one coordinator's checkpoints win, which its own model
  covers, and that voters keep their files.
- Liveness.

## Running

```sh
spec/run.sh quick                  # typecheck and simulation: Node only
JOBS=4 WORKERS=3 spec/run.sh       # and TLC, which needs Java 17 or later
JOBS=3 WORKERS=4 spec/run.sh deep  # the Deep instances alone
```

On 14 cores the whole of `run.sh` takes some tens of minutes, `failover`,
`paused` and `wholeLease` most of it, and `deep` over an hour.

`QUINT="npx --yes @informalsystems/quint@0.35.0"` does without an installed
quint.
