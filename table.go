package entity

import (
	"cmp"
	"errors"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"braid.services/proc"

	entityv1 "braid.services/entity/proto/braid/entity/v1"
)

// maxState is how large what the coordinator keeps may be, encoded, for
// another host to join. leader takes a third more, for what then changes.
const maxState = 384 << 10

var (
	errLeft   = errors.New("entity: the host has left")
	errStale  = errors.New("entity: a later renewal was taken")
	errTooBig = errors.New("entity: the coordinator can keep no more hosts or kinds")
)

// table is what the coordinator knows and decides. It reads no clock and
// sends nothing: the coordinator tells it the time, and carries out what
// changed. spec/lease.qnt is the model of one shard of it.
type table struct {
	term   uint64        // the coordinator's
	lease  time.Duration // what a host is granted
	shards int           // how many a kind first seen now has
	// Grants of earlier coordinators may last until grace.
	grace   time.Time
	longest time.Duration // the longest lease that may be out: State.lease
	epoch   uint64        // the last one given
	kinds   map[string]*kind

	changed bool                  // what is kept is no longer what was last encoded
	hurry   map[proc.PID]struct{} // the hosts whose shards changed
}

type kind struct {
	shards []shard
	hosts  map[proc.PID]*host
	left   map[proc.PID]time.Time // hosts that left, until when to remember them
}

type shard struct {
	owner   proc.PID // zero for none
	epoch   uint64
	revoked bool // the owner is granted it no more, and may still have it
}

// host is a member of a kind.
type host struct {
	number  uint64    // of its last Renew
	heard   time.Time // when; zero if not since this coordinator started
	expires time.Time // when its shards are free, if it is not heard from
}

// newTable is the table of a coordinator that starts at now from what the
// last one kept.
func newTable(s *entityv1.State, term uint64, lease time.Duration, shards int, now time.Time) *table {
	longest := max(lease, s.GetLease().AsDuration())
	t := &table{
		term:    term,
		lease:   lease,
		shards:  shards,
		grace:   now.Add(longest),
		longest: longest,
		epoch:   s.GetEpoch(),
		kinds:   map[string]*kind{},
		changed: longest != s.GetLease().AsDuration(),
		hurry:   map[proc.PID]struct{}{},
	}
	if t.epoch == 0 {
		t.epoch, t.changed = uint64(now.UnixMilli()), true
	}
	for name, kept := range s.GetKinds() {
		k := newKind(len(kept.GetOwners()))
		for i, place := range kept.GetOwners() {
			k.shards[i].epoch = kept.GetEpochs()[i]
			if place == 0 {
				continue
			}
			owner := proc.PIDFromProto(kept.GetHosts()[place-1])
			k.shards[i].owner = owner
			k.hosts[owner] = &host{expires: t.grace}
		}
		t.kinds[name] = k
	}
	return t
}

func newKind(shards int) *kind {
	return &kind{shards: make([]shard, shards), hosts: map[proc.PID]*host{}, left: map[proc.PID]time.Time{}}
}

// state is what is to be kept.
func (t *table) state() *entityv1.State {
	s := &entityv1.State{Epoch: t.epoch, Lease: durationpb.New(t.longest), Kinds: map[string]*entityv1.Kind{}}
	for name, k := range t.kinds {
		s.Kinds[name] = k.proto()
	}
	return s
}

func (k *kind) proto() *entityv1.Kind {
	p := &entityv1.Kind{Owners: make([]uint32, len(k.shards)), Epochs: make([]uint64, len(k.shards))}
	places := map[proc.PID]uint32{}
	for i, s := range k.shards {
		p.Epochs[i] = s.epoch
		if s.owner.IsZero() {
			continue
		}
		place, ok := places[s.owner]
		if !ok {
			p.Hosts = append(p.Hosts, s.owner.Proto())
			place = uint32(len(p.Hosts))
			places[s.owner] = place
		}
		p.Owners[i] = place
	}
	return p
}

// look is who has the shards of a kind.
func (t *table) look(name string) *entityv1.Kind {
	if k := t.kinds[name]; k != nil {
		return k.proto()
	}
	return &entityv1.Kind{}
}

// renew takes a host's renewal, which came at now.
func (t *table) renew(r *entityv1.Renew, now time.Time) error {
	k, pid := t.kinds[r.GetKind()], proc.PIDFromProto(r.GetHost())
	if k == nil {
		k = newKind(t.shards)
	}
	if _, ok := k.left[pid]; ok {
		return errLeft
	}
	h := k.hosts[pid]
	if h == nil {
		if proto.Size(t.state()) > maxState {
			return errTooBig
		}
		h = &host{}
		k.hosts[pid] = h
		if t.kinds[r.GetKind()] == nil {
			t.kinds[r.GetKind()], t.changed = k, true
		}
	}
	if r.GetNumber() <= h.number {
		return errStale
	}
	h.number, h.heard = r.GetNumber(), now
	// A grant of an earlier coordinator may outlast this one.
	h.expires = later(now.Add(t.lease), t.grace)

	// A host that has yet to take a grant of this term may still take one of
	// the term before, and so have a shard after it said that it does not.
	heeds := r.GetTerm() == t.term
	holding := make(map[uint32]bool, len(r.GetHolding()))
	for _, i := range r.GetHolding() {
		holding[i] = true
	}
	for i := range k.shards {
		if s := &k.shards[i]; s.owner == pid && (r.GetLeaving() || s.revoked && heeds && !holding[uint32(i)]) {
			t.free(s)
		}
	}
	if r.GetLeaving() {
		delete(k.hosts, pid)
		k.left[pid] = h.expires
	}
	t.plan(k, now)
	return nil
}

// grant is the shards of a kind that the host pid has.
func (t *table) grant(name string, pid proc.PID) *entityv1.Grant {
	k := t.kinds[name]
	g := &entityv1.Grant{Lease: durationpb.New(t.lease), Shards: uint32(len(k.shards)), Term: t.term}
	for i, s := range k.shards {
		if s.owner == pid && !s.revoked {
			g.Held, g.Epochs = append(g.Held, uint32(i)), append(g.Epochs, s.epoch)
		}
	}
	return g
}

// tick takes the shards of the hosts whose leases have ended by now.
func (t *table) tick(now time.Time) {
	if t.longest != t.lease && !now.Before(t.grace) {
		t.longest, t.changed = t.lease, true
	}
	for _, k := range t.kinds {
		maps.DeleteFunc(k.left, func(_ proc.PID, until time.Time) bool { return !now.Before(until) })
		maps.DeleteFunc(k.hosts, func(pid proc.PID, h *host) bool {
			if now.Before(h.expires) {
				return false
			}
			for i := range k.shards {
				if k.shards[i].owner == pid {
					t.free(&k.shards[i])
				}
			}
			return true
		})
		t.plan(k, now)
	}
}

func (t *table) free(s *shard) {
	s.owner, s.revoked, t.changed = proc.PID{}, false, true
}

// plan gives the free shards to the hosts that have the fewest, and revokes
// what the others have too many of, so that no two hosts are more than one
// apart once it is done. A host that has been quiet for half a lease gets
// none, and keeps what it has.
func (t *table) plan(k *kind, now time.Time) {
	has := map[proc.PID][]int{} // the shards of each host that stay with it
	for pid, h := range k.hosts {
		if !h.heard.IsZero() && now.Sub(h.heard) <= t.lease/2 {
			has[pid] = nil
		}
	}
	if len(has) == 0 {
		return
	}
	hosts := slices.SortedFunc(maps.Keys(has), comparePID)
	load := map[proc.PID]int{} // how many each has, or is to have
	byLoad := func(a, b proc.PID) int { return cmp.Compare(load[a], load[b]) }
	var free []int
	revoked := 0
	for i, s := range k.shards {
		switch _, ok := has[s.owner]; {
		case s.owner.IsZero():
			free = append(free, i)
		case s.revoked:
			revoked++
		case ok:
			has[s.owner] = append(has[s.owner], i)
			load[s.owner]++
		}
	}
	for _, i := range free {
		to := slices.MinFunc(hosts, byLoad)
		has[to] = append(has[to], i)
		load[to]++
		t.epoch++
		k.shards[i] = shard{owner: to, epoch: t.epoch}
		t.changed, t.hurry[to] = true, struct{}{}
	}
	// A shard on its way will go to whoever has the fewest.
	for range revoked {
		load[slices.MinFunc(hosts, byLoad)]++
	}
	for {
		from, to := slices.MaxFunc(hosts, byLoad), slices.MinFunc(hosts, byLoad)
		if load[from]-load[to] <= 1 {
			return
		}
		// from has one to give: what is on its way went to those with the
		// fewest, which that leaves no more than one above the rest.
		last := len(has[from]) - 1
		k.shards[has[from][last]].revoked = true
		has[from] = has[from][:last]
		load[from]--
		load[to]++
		t.hurry[from] = struct{}{}
	}
}

func comparePID(a, b proc.PID) int {
	return cmp.Or(cmp.Compare(a.Node, b.Node), cmp.Compare(a.Incarnation, b.Incarnation), cmp.Compare(a.ID, b.ID))
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
