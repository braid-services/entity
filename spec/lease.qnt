// How one shard goes from node to node: a coordinator, which leader keeps
// one of at a time, says which host has the shard; the host renews a lease
// to keep it, and runs the shard's entities while the lease lasts. Shards do
// not affect one another, so one stands for all. README.md says what each
// action stands for, and what is left out.
//
// Times are kept as what is left of them, or what has gone by, so nothing
// bounds the clock, nor how often a host renews. A renewal or its answer may
// be lost, or take any time; those of one host reach a coordinator in the
// order they were sent.
module lease {
  // The code as it is: BUG is "". Otherwise one bug put back, by the name
  // of its variant at the end of this file.
  const BUG: str
  const HOSTS: Set[int]
  const LEASES: List[int] // the lease each coordinator in turn is configured with; as many as there may be
  // How long hosts may still find a coordinator that was replaced: less than
  // the quarter of a lease that they leave unused, or nothing holds.
  const OVERLAP: int
  const MAX_EPOCH: int    // how often the shard is given
  const MAX_FLIGHT: int   // renewals of a host on their way at once
  // Whether hosts act on their clocks in time: a host's entities have ended
  // by the time its lease lapses. Without it only the epochs hold.
  const TIMELY: bool

  type Host = {
    served: int,   // the epoch it may start entities under, or 0
    runs: int,     // the epoch of the entity that runs, or 0
    rest: int,     // of its lease, by its own count; 0 once it lapsed
    age: int,      // of its last renewal
    waiting: bool, // for the answer to it
    heeds: int,    // the last coordinator whose answer it took, or NONE
    gone: bool,    // crashed or left: it renews no more, as a restart is another host
  }
  type Renew = {
    stale: bool,   // it went to the coordinator that was since replaced
    live: bool,    // the host still waits for the answer
    holds: bool,   // the host may have the shard yet
    heeds: bool,   // the host took an answer of the coordinator it asks
    leaving: bool,
  }
  type Grant = { epoch: int, lease: int, by: int }
  // A coordinator: what it keeps by checkpoints, and what only it knows.
  type Coord = {
    owner: int, epoch: int, longest: int,  // kept: State
    id: int, revoked: bool,
    grace: int,           // how much longer a grant of an earlier one may last
    age: int,             // since it started, up to OVERLAP + 1
    expires: int -> int,  // how long until each host's shard is free
  }

  pure val NONE = -1
  pure def max2(a: int, b: int): int = if (a > b) a else b
  pure def less(a: int): int = max2(a - 1, 0)
  // How much of a lease a host uses: three quarters.
  pure def used(l: int): int = if (BUG == "wholeLease") l else l * 3 / 4
  // An answer older than this is of no use, however much older.
  pure val OLD = LEASES.foldl(0, (m, l) => max2(m, l))

  var hosts: int -> Host
  var flight: int -> List[Renew] // each host's renewals on their way, oldest first
  var grants: int -> Set[Grant]  // the answers on their way to each
  var cur: Coord
  var old: Coord // the one before, which may not know it was replaced

  pure val idle: Host = { served: 0, runs: 0, rest: 0, age: 0, waiting: false, heeds: NONE, gone: false }

  // Coordinator number id starts from what the last one kept: a host may
  // hold a grant it knows nothing of, for the longest lease that may be out.
  pure def started(kept: Coord, id: int): Coord = {
    val mine = LEASES[id]
    // Once its grace is over, a coordinator forgets the leases before its own.
    val before = if (kept.grace == 0) LEASES[kept.id] else kept.longest
    val longest = if (BUG == "forgetsLease") mine else max2(before, mine)
    { owner: kept.owner, epoch: kept.epoch, longest: longest, id: id, revoked: false, grace: longest, age: 0,
      expires: HOSTS.mapBy(_ => if (BUG == "noGrace") 0 else longest) }
  }

  // The coordinator that was replaced takes no shard from anyone.
  pure def replaced(c: Coord): Coord = { ...c, grace: 0, age: 0, expires: HOSTS.mapBy(_ => 0) }

  pure val first: Coord = {
    owner: NONE, epoch: 0, longest: LEASES[0], id: 0, revoked: false, grace: 0, age: 0,
    expires: HOSTS.mapBy(_ => 0),
  }

  action init = all {
    hosts' = HOSTS.mapBy(_ => idle),
    flight' = HOSTS.mapBy(_ => List()),
    grants' = HOSTS.mapBy(_ => Set()),
    cur' = first,
    old' = replaced(first),
  }

  // What no step reads any more is cleared, for TLC to visit once what
  // differs only in it.
  pure def tidy(x: Host): Host = { ...x,
    age: if (x.waiting or BUG == "lateAnswer") x.age else 0,
    rest: if (x.served != 0 or x.runs != 0) x.rest else 0 }

  // ---------- the clock ----------

  pure def tick(c: Coord): Coord = { ...c,
    grace: less(c.grace), age: if (c.age > OVERLAP) c.age else c.age + 1, expires: HOSTS.mapBy(h => less(c.expires.get(h))) }

  // A lease that lapsed has been acted on before the clock goes on.
  action Tick = all {
    TIMELY implies HOSTS.forall(h => hosts.get(h).rest > 0 or (hosts.get(h).served == 0 and hosts.get(h).runs == 0)),
    hosts' = HOSTS.mapBy(h => {
      val x = hosts.get(h)
      tidy({ ...x, rest: less(x.rest), age: if (x.age >= OLD) x.age else x.age + 1 })
    }),
    cur' = tick(cur),
    old' = old, flight' = flight, grants' = grants,
  }

  // ---------- a host ----------

  // The host renews, saying whether it may still have the shard: it serves
  // it, or an entity of it has yet to end. It finds the coordinator that
  // leads, or, for a moment, the one before.
  action Ask(h: int, leaving: bool, stale: bool): bool = {
    val x = hosts.get(h)
    all {
      not(x.gone), not(x.waiting), length(flight.get(h)) < MAX_FLIGHT,
      leaving implies (x.served == 0 and x.runs == 0),
      stale implies (cur.id > 0 and cur.age <= OVERLAP),
      flight' = flight.setBy(h, rs => rs.append({ stale: stale, live: true, leaving: leaving,
        heeds: x.heeds == (if (stale) old.id else cur.id),
        holds: x.served != 0 or (x.runs != 0 and BUG != "forgetsRunning") })),
      hosts' = hosts.set(h, { ...x, age: 0, waiting: not(leaving), gone: leaving }),
      grants' = grants, cur' = cur, old' = old,
    }
  }

  pure def abandoned(rs: List[Renew]): List[Renew] =
    rs.foldl(List(), (l, r) => l.append({ ...r, live: BUG == "lateAnswer" }))

  // No answer came in time: one that still comes is dropped.
  action GiveUp(h: int): bool = all {
    hosts.get(h).waiting,
    hosts' = hosts.setBy(h, x => tidy({ ...x, waiting: false })),
    flight' = flight.setBy(h, rs => abandoned(rs)),
    grants' = if (BUG == "lateAnswer") grants else grants.set(h, Set()),
    cur' = cur, old' = old,
  }

  // The answer: the lease counts from when it was asked for. One of a
  // coordinator before the last it heard is dropped.
  action Take(h: int, g: Grant): bool = {
    val x = hosts.get(h)
    val rest = used(g.lease) - (if (BUG == "fromAnswer") 0 else x.age)
    all {
      not(x.gone),
      grants' = grants.setBy(h, gs => gs.exclude(Set(g))),
      hosts' = hosts.set(h, tidy(
        if (rest > 0 and (g.by >= x.heeds or BUG == "heedsAny")) { ...x, waiting: false, rest: rest, served: g.epoch, heeds: max2(g.by, x.heeds) }
        else { ...x, waiting: false })),
      flight' = flight, cur' = cur, old' = old,
    }
  }

  action Lapse(h: int): bool = all {
    hosts.get(h).served != 0, hosts.get(h).rest == 0,
    hosts' = hosts.setBy(h, x => { ...x, served: 0 }),
    flight' = flight, grants' = grants, cur' = cur, old' = old,
  }

  // The first message for the entity's key.
  action Start(h: int): bool = all {
    hosts.get(h).served != 0, hosts.get(h).runs == 0, hosts.get(h).rest > 0,
    hosts' = hosts.setBy(h, x => { ...x, runs: x.served }),
    flight' = flight, grants' = grants, cur' = cur, old' = old,
  }

  // The entity ends: idle, failed, or told to, as the shard is served no
  // more or under another epoch.
  action End(h: int): bool = all {
    hosts.get(h).runs != 0,
    hosts' = hosts.setBy(h, x => tidy({ ...x, runs: 0 })),
    flight' = flight, grants' = grants, cur' = cur, old' = old,
  }

  // The host's process fails. Its entities are told to end, and have not yet.
  action Crash(h: int): bool = all {
    not(hosts.get(h).gone),
    hosts' = hosts.setBy(h, x => { ...x, served: 0, waiting: false, age: 0, gone: true,
      rest: if (x.runs != 0) x.rest else 0 }),
    flight' = flight.setBy(h, rs => abandoned(rs)),
    grants' = grants.set(h, Set()),
    cur' = cur, old' = old,
  }

  // ---------- the coordinator ----------

  pure def release(c: Coord): Coord = { ...c, owner: NONE, revoked: false }
  pure def give(c: Coord, h: int): Coord =
    { ...c, owner: h, revoked: false, epoch: if (BUG == "sameEpoch") 1 else c.epoch + 1 }
  pure def canGive(c: Coord): bool = c.owner == NONE and (c.epoch < MAX_EPOCH or BUG == "sameEpoch")

  // A host that has yet to take an answer of this coordinator may still take
  // one of the coordinator before it, and so have the shard after it said
  // that it does not.
  pure def heard(c: Coord, h: int, r: Renew): Coord = {
    val seen = { ...c, expires: c.expires.set(h, max2(LEASES[c.id], c.grace)) }
    val freed = c.owner == h and (r.leaving or (c.revoked and (r.heeds or BUG == "believesAny") and (not(r.holds) or BUG == "releasesHeld")))
    if (freed) release(seen) else seen
  }

  pure def answer(c: Coord, h: int, r: Renew): Set[Grant] =
    if (r.live and not(r.leaving)) Set({ lease: LEASES[c.id], by: c.id, epoch: if (c.owner == h and not(c.revoked)) c.epoch else 0 })
    else Set()

  // What is still on its way once the renewal at i was taken: none sent
  // before it to the same coordinator.
  pure def after(rs: List[Renew], i: int): List[Renew] =
    rs.foldl({ rest: List(), j: 0 }, (x, r) => {
      val stays = x.j != i and (x.j > i or r.stale != rs[i].stale or BUG == "outOfOrder")
      { rest: if (stays) x.rest.append(r) else x.rest, j: x.j + 1 }
    }).rest

  // The coordinator takes a renewal, and may at once give the shard, if it
  // is free, to any host. What it changed is kept before it answers.
  action Hear(h: int, i: int): bool = {
    val r = flight.get(h)[i]
    val c = heard(cur, h, r)
    all {
      not(r.stale),
      nondet dest = HOSTS.union(Set(NONE)).oneOf()
      val given = if (dest != NONE and canGive(c)) give(c, dest) else c
      all {
        cur' = given,
        grants' = grants.setBy(h, gs => gs.union(answer(given, h, r))),
      },
      flight' = flight.setBy(h, rs => after(rs, i)),
      hosts' = hosts, old' = old,
    }
  }

  // One that was replaced answers from what it knows. It keeps nothing, as
  // no majority takes its checkpoints, and so gives nothing anew.
  action HearOld(h: int, i: int): bool = {
    val r = flight.get(h)[i]
    all {
      r.stale,
      grants' = grants.setBy(h, gs => gs.union(answer(old, h, r))),
      flight' = flight.setBy(h, rs => after(rs, i)),
      hosts' = hosts, cur' = cur, old' = old,
    }
  }

  action Lose(h: int): bool = all {
    length(flight.get(h)) > 0,
    flight' = flight.setBy(h, rs => tail(rs)),
    hosts' = hosts, grants' = grants, cur' = cur, old' = old,
  }

  action Give(h: int): bool = all {
    canGive(cur),
    cur' = give(cur, h),
    hosts' = hosts, flight' = flight, grants' = grants, old' = old,
  }

  // To even out the hosts: the owner is told with its next answer.
  action Revoke = all {
    cur.owner != NONE, not(cur.revoked),
    cur' = { ...cur, revoked: true },
    hosts' = hosts, flight' = flight, grants' = grants, old' = old,
  }

  action Expire = all {
    cur.owner != NONE, cur.expires.get(cur.owner) == 0,
    cur' = release(cur),
    hosts' = hosts, flight' = flight, grants' = grants, old' = old,
  }

  // Another node is elected, and starts from what the last one kept. What
  // was on its way to the last but one is lost.
  action Replace = all {
    cur.id + 1 < length(LEASES),
    old' = replaced(cur),
    cur' = started(cur, cur.id + 1),
    flight' = HOSTS.mapBy(h => flight.get(h).select(r => not(r.stale)).foldl(List(), (l, r) => l.append({ ...r, stale: true }))),
    hosts' = hosts, grants' = grants,
  }

  action step = any {
    Tick, Revoke, Expire, Replace,
    nondet h = HOSTS.oneOf()
    any {
      Ask(h, false, false), Ask(h, false, true), Ask(h, true, false), GiveUp(h), Lapse(h), Start(h), End(h), Crash(h),
      Give(h), Lose(h),
      all { length(flight.get(h)) > 0, nondet i = flight.get(h).indices().oneOf() any { Hear(h, i), HearOld(h, i) } },
      all { grants.get(h) != Set(), nondet g = grants.get(h).oneOf() Take(h, g) },
    },
  }

  // ---------- what is promised ----------

  // One entity of a key at a time, as long as hosts act on their clocks.
  val Exclusive = tuples(HOSTS, HOSTS).forall(((a, b)) =>
    a != b implies (hosts.get(a).runs == 0 or hosts.get(b).runs == 0))

  // Whatever the clocks do, no two hosts run a key under one epoch, and none
  // under one the coordinator has yet to give: a write that is refused once
  // a newer epoch was seen is refused from every host but the last.
  val Fenced = and {
    tuples(HOSTS, HOSTS).forall(((a, b)) => a != b implies
      (hosts.get(a).runs == 0 or hosts.get(a).runs != hosts.get(b).runs)),
    HOSTS.forall(h => hosts.get(h).runs <= cur.epoch),
  }

  val Safety = Exclusive and Fenced

  // ---------- what must be reached ----------

  val ran = HOSTS.filter(h => hosts.get(h).runs != 0)
  // The shard went to a second host.
  val Moved = ran.exists(h => hosts.get(h).runs == 2)
  // It did after the coordinator was replaced.
  val MovedAfter = cur.id == 1 and cur.age > OVERLAP and Moved
  // An entity runs on by a lease that the replaced coordinator prolonged
  // after it was: more of it is left than one asked for before could have.
  val OldAnswers = cur.id == 1 and ran.exists(h => hosts.get(h).rest + (LEASES[0] - cur.grace) > used(LEASES[0]))
}

// The code as it is.
module moves {
  import lease(BUG = "", HOSTS = Set(0, 1), LEASES = [4], OVERLAP = 0, MAX_EPOCH = 3, MAX_FLIGHT = 2, TIMELY = true).*
}
module failover {
  import lease(BUG = "", HOSTS = Set(0, 1), LEASES = [4, 4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = true).*
}
// The lease was made shorter.
module shorter {
  import lease(BUG = "", HOSTS = Set(0, 1), LEASES = [8, 4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = true).*
}
// Clocks that stop: only the epochs hold (Fenced).
module paused {
  import lease(BUG = "", HOSTS = Set(0, 1), LEASES = [4, 4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = false).*
}

// The same with a replaced coordinator that is still found for a while, a
// coordinator more, or an epoch more:
// tens of millions of states each (run.sh deep).
module failoverDeep {
  import lease(BUG = "", HOSTS = Set(0, 1), LEASES = [8, 8], OVERLAP = 1, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = true).*
}
module shorterDeep {
  import lease(BUG = "", HOSTS = Set(0, 1), LEASES = [8, 4, 4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = true).*
}
module pausedDeep {
  import lease(BUG = "", HOSTS = Set(0, 1), LEASES = [4, 4], OVERLAP = 0, MAX_EPOCH = 3, MAX_FLIGHT = 1, TIMELY = false).*
}
// Larger than TLC covers: simulated.
module wide {
  import lease(BUG = "", HOSTS = Set(0, 1, 2), LEASES = [8, 8, 4, 8], OVERLAP = 1, MAX_EPOCH = 20, MAX_FLIGHT = 3, TIMELY = true).*
}

// Bugs, each of which must break the property named. An instance above with
// the same constants, or larger ones, holds without the bug.
// A new coordinator takes the hosts it has not heard from for lost (Exclusive).
module noGrace {
  import lease(BUG = "noGrace", HOSTS = Set(0, 1), LEASES = [4, 4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = true).*
}
// A host counts its lease from the answer, not from when it asked (Exclusive).
module fromAnswer {
  import lease(BUG = "fromAnswer", HOSTS = Set(0, 1), LEASES = [4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = true).*
}
// A host uses its whole lease, with nothing left for a coordinator that was
// replaced and does not know (Exclusive).
module wholeLease {
  import lease(BUG = "wholeLease", HOSTS = Set(0, 1), LEASES = [8, 8], OVERLAP = 1, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = true).*
}
// A renewal says which shards are served, not which still have entities (Exclusive).
module forgetsRunning {
  import lease(BUG = "forgetsRunning", HOSTS = Set(0, 1), LEASES = [4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = true).*
}
// A shard is released by the owner's next renewal, whatever it holds (Exclusive).
module releasesHeld {
  import lease(BUG = "releasesHeld", HOSTS = Set(0, 1), LEASES = [4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = true).*
}
// An answer is taken after the host gave up on it (Exclusive).
module lateAnswer {
  import lease(BUG = "lateAnswer", HOSTS = Set(0, 1), LEASES = [4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 2, TIMELY = true).*
}
// A renewal is taken after a later one (Exclusive).
module outOfOrder {
  import lease(BUG = "outOfOrder", HOSTS = Set(0, 1), LEASES = [4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 2, TIMELY = true).*
}
// A host takes the answer of a coordinator that was replaced after one of
// the coordinator that did (Exclusive).
module heedsAny {
  import lease(BUG = "heedsAny", HOSTS = Set(0, 1), LEASES = [4, 4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = true).*
}
// A coordinator believes a host that may yet take an answer of the one
// before (Exclusive).
module believesAny {
  import lease(BUG = "believesAny", HOSTS = Set(0, 1), LEASES = [4, 4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = true).*
}
// A lease made shorter is all a new coordinator waits for (Exclusive).
module forgetsLease {
  import lease(BUG = "forgetsLease", HOSTS = Set(0, 1), LEASES = [8, 4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = true).*
}
// A shard keeps its epoch as it moves (Fenced).
module sameEpoch {
  import lease(BUG = "sameEpoch", HOSTS = Set(0, 1), LEASES = [4], OVERLAP = 0, MAX_EPOCH = 2, MAX_FLIGHT = 1, TIMELY = false).*
}
