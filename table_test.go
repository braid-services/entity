package entity

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"

	entityv1 "braid.services/entity/proto/braid/entity/v1"
)

// bench drives a table as hosts that do as they are told would.
type bench struct {
	t     *testing.T
	table *table
	now   time.Time
	last  map[proc.PID]uint64
	holds map[proc.PID][]uint32
	terms map[proc.PID]uint64
}

func newBench(t *testing.T, shards int) *bench {
	now := time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)
	return &bench{t: t, now: now, table: newTable(&entityv1.State{}, 1, 8*time.Second, shards, now),
		last: map[proc.PID]uint64{}, holds: map[proc.PID][]uint32{}, terms: map[proc.PID]uint64{}}
}

func pid(node string) proc.PID { return proc.PID{Node: node, Incarnation: 1, ID: 1} }

func (b *bench) renew(node string) *entityv1.Grant {
	b.t.Helper()
	p := pid(node)
	b.last[p]++
	r := &entityv1.Renew{Kind: "k", Host: p.Proto(), Number: b.last[p], Holding: b.holds[p], Term: b.terms[p]}
	if err := b.table.renew(r, b.now); err != nil {
		b.t.Fatal(err)
	}
	g := b.table.grant("k", p)
	b.holds[p], b.terms[p] = g.GetHeld(), g.GetTerm()
	return g
}

// settle has the nodes renew until nothing changes, and returns how many
// shards each has.
func (b *bench) settle(nodes ...string) map[string]int {
	b.t.Helper()
	has := map[string]int{}
	for range 4 {
		for _, n := range nodes {
			has[n] = len(b.renew(n).GetHeld())
		}
	}
	return has
}

// shared checks that every shard has one of the nodes for an owner, and
// that no two nodes are more than one apart.
func (b *bench) shared(nodes ...string) {
	b.t.Helper()
	has := b.settle(nodes...)
	sum, least, most := 0, len(b.table.kinds["k"].shards), 0
	for _, n := range has {
		sum, least, most = sum+n, min(least, n), max(most, n)
	}
	if sum != len(b.table.kinds["k"].shards) || most-least > 1 {
		b.t.Fatalf("shards are not shared evenly: %v", has)
	}
}

func TestTableShares(t *testing.T) {
	for _, shards := range []int{1, 7, 256} {
		t.Run(fmt.Sprint(shards), func(t *testing.T) {
			b := newBench(t, shards)
			b.shared("a")
			b.shared("a", "b")
			b.shared("a", "b", "c")
			b.shared("a", "b", "c", "d", "e")
			b.now = b.now.Add(4 * time.Second)
			b.settle("a", "b") // c, d and e go quiet
			b.now = b.now.Add(4 * time.Second)
			b.table.tick(b.now)
			b.shared("a", "b")
		})
	}
}

// Every time a shard is given, it is under an epoch never given before.
func TestTableEpochsGrow(t *testing.T) {
	b := newBench(t, 16)
	r := rand.New(rand.NewPCG(1, 2))
	given := map[uint64]string{}
	newest := map[uint32]uint64{}
	for range 2000 {
		node := string(rune('a' + r.IntN(5)))
		g := b.renew(node)
		for i, s := range g.GetHeld() {
			e := g.GetEpochs()[i]
			if of := fmt.Sprint(node, s); given[e] != "" && given[e] != of {
				t.Fatalf("epoch %d is of %s and of %s", e, given[e], of)
			} else {
				given[e] = of
			}
			if e < newest[s] {
				t.Fatalf("shard %d was given under %d after %d", s, e, newest[s])
			}
			newest[s] = e
		}
		b.now = b.now.Add(time.Duration(r.IntN(1500)) * time.Millisecond)
		b.table.tick(b.now)
	}
}

// A shard that is to move stays its owner's until the owner says it holds
// it no more.
func TestTableWaitsForTheOwner(t *testing.T) {
	b := newBench(t, 2)
	b.renew("a")
	a := pid("a")
	if g := b.renew("b"); len(g.GetHeld()) != 0 {
		t.Fatalf("b was given %v at once", g.GetHeld())
	}
	b.renew("a") // hears that one is to go, and holds both still
	b.holds[a] = []uint32{0, 1}
	if g := b.renew("a"); len(g.GetHeld()) != 1 {
		t.Fatalf("a is granted %v", g.GetHeld())
	}
	if g := b.renew("b"); len(g.GetHeld()) != 0 {
		t.Fatalf("b was given %v, which a holds", g.GetHeld())
	}
	b.renew("a") // now with the one it was granted
	if g := b.renew("b"); len(g.GetHeld()) != 1 {
		t.Fatalf("b was given %v", g.GetHeld())
	}
}

// What a coordinator kept, the next one starts from: owners and epochs as
// they were, and no shard of a host taken before the longest lease that may
// be out has gone by.
func TestTableStartsFromWhatWasKept(t *testing.T) {
	b := newBench(t, 8)
	b.shared("a", "b")
	kept := b.table.state()
	next := newTable(kept, 2, 2*time.Second, 99, b.now)
	if got := next.state(); !proto.Equal(got.GetKinds()["k"], kept.GetKinds()["k"]) || got.GetEpoch() != kept.GetEpoch() {
		t.Fatalf("kept\n%v\nread as\n%v", kept, got)
	}
	owned := func(node string) (n int) {
		for _, s := range next.kinds["k"].shards {
			if s.owner == pid(node) {
				n++
			}
		}
		return n
	}
	// a renews with it, by its shorter lease; b does not.
	r := &entityv1.Renew{Kind: "k", Host: pid("a").Proto(), Number: 1e6, Holding: b.holds[pid("a")]}
	for at := time.Second; at < 8*time.Second; at += time.Second {
		r.Number++
		if err := next.renew(r, b.now.Add(at)); err != nil {
			t.Fatal(err)
		}
		next.tick(b.now.Add(at))
		if next.state().GetLease().AsDuration() != 8*time.Second {
			t.Fatalf("after %v it forgot that a lease of 8s may be out", at)
		}
	}
	if owned("a") != 4 || owned("b") != 4 {
		t.Fatalf("a has %d and b %d before the lease of 8s ended", owned("a"), owned("b"))
	}
	next.tick(b.now.Add(8 * time.Second))
	if owned("a") != 8 || next.state().GetLease().AsDuration() != 2*time.Second {
		t.Fatalf("a has %d after it, under a lease of %v", owned("a"), next.state().GetLease().AsDuration())
	}
}

// A host that never took a grant of this term may yet take one of the last:
// what it says it does not hold stays its own until it did.
func TestTableBelievesWhoHeedsIt(t *testing.T) {
	b := newBench(t, 2)
	b.renew("a")
	b.table = newTable(b.table.state(), 2, 8*time.Second, 2, b.now)
	a := pid("a")
	b.renew("b")
	b.renew("a") // one of its two shards is to go to b
	for range 2 {
		b.holds[a], b.terms[a] = nil, 1 // but the answer was lost
		b.renew("a")
		if g := b.renew("b"); len(g.GetHeld()) != 0 {
			t.Fatalf("b was given %v, which a may yet be granted in term 1", g.GetHeld())
		}
	}
	b.renew("a") // now it took one of term 2
	if g := b.renew("b"); len(g.GetHeld()) != 1 {
		t.Fatalf("b was given %v", g.GetHeld())
	}
}

func TestTableRefuses(t *testing.T) {
	b := newBench(t, 4)
	b.renew("a")
	r := &entityv1.Renew{Kind: "k", Host: pid("a").Proto(), Number: b.last[pid("a")]}
	if err := b.table.renew(r, b.now); !errors.Is(err, errStale) {
		t.Errorf("a renewal taken twice: %v", err)
	}
	r.Number++
	r.Leaving = true
	if err := b.table.renew(r, b.now); err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(b.table.kinds["k"].shards, func(s shard) bool { return !s.owner.IsZero() }) {
		t.Error("a host that left has shards")
	}
	r.Number++
	r.Leaving = false
	if err := b.table.renew(r, b.now); !errors.Is(err, errLeft) {
		t.Errorf("a renewal of a host that left: %v", err)
	}
	b.table.tick(b.now.Add(8 * time.Second))
	if n := len(b.table.kinds["k"].left); n != 0 {
		t.Errorf("%d hosts that left are remembered", n)
	}

	big := newBench(t, 4096)
	var err error
	for i := 0; err == nil && i < 1000; i++ {
		err = big.table.renew(&entityv1.Renew{Kind: fmt.Sprint(i), Host: pid("a").Proto(), Number: 1}, big.now)
	}
	if !errors.Is(err, errTooBig) {
		t.Errorf("kinds without end: %v", err)
	}
	if n := proto.Size(big.table.state()); n > 512<<10 {
		t.Errorf("%d bytes to keep, over what leader takes", n)
	}
}
