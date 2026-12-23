package entity

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/actor"
	"braid.services/leader"
	"braid.services/proc"
	"braid.services/proc/proctest"

	entityv1 "braid.services/entity/proto/braid/entity/v1"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// scripted is a coordinator that answers as a test says, and keeps what it
// was asked.
type scripted struct {
	actor.CallsOnly[proto.Message]
	answer func(r *entityv1.Renew) (*entityv1.Grant, error)
	host   *procv1.PID // who renewed, and so has the one shard
}

func (s *scripted) HandleCall(_ context.Context, req proto.Message) (proto.Message, error) {
	switch r := req.(type) {
	case *entityv1.Look:
		if s.host == nil {
			return &entityv1.Kind{}, nil
		}
		return &entityv1.Kind{Hosts: []*procv1.PID{s.host}, Owners: []uint32{1}, Epochs: []uint64{1}}, nil
	case *entityv1.Renew:
		s.host = r.GetHost()
		g, err := s.answer(r)
		if g == nil && err == nil {
			return nil, actor.ErrNoReply
		}
		return g, err
	}
	return nil, proc.ErrType
}

// hosting runs a host of one shard on node a, under a scripted coordinator.
func hosting(t *testing.T, answer func(r *entityv1.Renew) (*entityv1.Grant, error), entity func(*proc.Process[*wrapperspb.StringValue]) error) (*proc.Node, *Kind[*wrapperspb.StringValue]) {
	t.Helper()
	n := proctest.New(t, "a").Node("a")
	cluster := leader.Cluster{Name: "c", Voters: []string{"a"}}
	_, err := leader.Start(n, leader.Spec[*emptypb.Empty]{Cluster: cluster, Store: leader.Memory(),
		Singleton: func(*leader.Lease[*emptypb.Empty], *emptypb.Empty) (actor.ChildSpec, error) {
			return actor.Child(coordinatorName(cluster), func() *scripted { return &scripted{answer: answer} }), nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	k, err := Start(n, Config[*wrapperspb.StringValue]{Name: "k", Cluster: cluster,
		New: func(Entity) func(*proc.Process[*wrapperspb.StringValue]) error { return entity }})
	if err != nil {
		t.Fatal(err)
	}
	return n, k
}

func granted(shards ...uint32) *entityv1.Grant {
	g := &entityv1.Grant{Lease: durationpb.New(8 * time.Second), Shards: 1, Held: shards}
	for range shards {
		g.Epochs = append(g.Epochs, 1)
	}
	return g
}

// The lease counts from when it was asked for, however late the answer.
func TestLeaseCountsFromTheAsking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var asked, ended time.Time
		n, k := hosting(t, func(*entityv1.Renew) (*entityv1.Grant, error) {
			if !asked.IsZero() {
				return nil, nil // never again
			}
			asked = time.Now()
			time.Sleep(1500 * time.Millisecond)
			return granted(0), nil
		}, func(p *proc.Process[*wrapperspb.StringValue]) error {
			<-p.Context().Done()
			ended = time.Now()
			return context.Cause(p.Context())
		})
		addr, err := k.Addr(t.Context(), n, "key")
		if err != nil {
			t.Fatal(err)
		}
		reason, err := n.Wait(t.Context(), addr)
		if err != nil || reason != ReasonLost {
			t.Fatalf("it ended for %q, %v", reason, err)
		}
		if d := ended.Sub(asked); d > 6*time.Second || d < 5*time.Second {
			t.Errorf("it was told to end %v after a lease of 8s was asked for", d)
		}
	})
}

// A shard that is to move is held for as long as an entity of it runs on.
func TestHoldsWhatRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var revoked, running atomic.Bool
		var held, free int
		n, k := hosting(t, func(r *entityv1.Renew) (*entityv1.Grant, error) {
			if !revoked.Load() {
				return granted(0), nil
			}
			switch holds := slices.Contains(r.GetHolding(), 0); {
			case holds:
				held++
			case running.Load():
				t.Error("the host says it holds nothing while an entity runs")
			default:
				free++
			}
			return granted(), nil
		}, func(p *proc.Process[*wrapperspb.StringValue]) error {
			running.Store(true)
			<-p.Context().Done()
			time.Sleep(5 * time.Second)
			running.Store(false)
			return context.Cause(p.Context())
		})
		addr, err := k.Addr(t.Context(), n, "key")
		if err != nil {
			t.Fatal(err)
		}
		revoked.Store(true)
		reason, err := n.Wait(t.Context(), addr)
		if err != nil || reason != ReasonMoved {
			t.Fatalf("it ended for %q, %v", reason, err)
		}
		synctest.Wait()
		if held < 2 || free == 0 {
			t.Errorf("held in %d renewals while it ran, and free in %d at once after", held, free)
		}
	})
}

// A grant of a coordinator that was replaced is not taken after one of the
// coordinator that did.
func TestTakesNoGrantOfAnEarlierTerm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var old atomic.Bool
		n, k := hosting(t, func(*entityv1.Renew) (*entityv1.Grant, error) {
			g := granted()
			g.Term = 2
			if old.Load() {
				g = granted(0)
				g.Term = 1
			}
			return g, nil
		}, func(p *proc.Process[*wrapperspb.StringValue]) error {
			_, err := p.Receive()
			return err
		})
		time.Sleep(3 * time.Second)
		old.Store(true)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		if addr, err := k.Addr(ctx, n, "key"); !errors.Is(err, ErrNoHost) {
			t.Errorf("an entity was opened under a grant of term 1 after one of 2: %v, %v", addr, err)
		}
	})
}

// A host whose lease lapsed opens nothing, even before its timer says so.
func TestLapsedHostOpensNothing(t *testing.T) {
	h := &entityHost[*wrapperspb.StringValue]{shards: 1, served: map[uint32]uint64{0: 1}, until: time.Now()}
	if _, err := h.HandleCall(t.Context(), &entityv1.Open{Key: "key"}); !errors.Is(err, errNotHere) {
		t.Errorf("%v", err)
	}
}

// A host whose node is stopping has the caller look elsewhere.
func TestStoppingHostOpensNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		got := make(chan error, 1)
		_, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
			<-p.Context().Done()
			h := &entityHost[*wrapperspb.StringValue]{self: p, shards: 1, served: map[uint32]uint64{0: 1}, until: time.Now().Add(time.Hour),
				k: &Kind[*wrapperspb.StringValue]{cfg: Config[*wrapperspb.StringValue]{Name: "k", New: func(Entity) func(*proc.Process[*wrapperspb.StringValue]) error { return nil }}}}
			_, err := h.HandleCall(t.Context(), &entityv1.Open{Key: "key"})
			got <- err
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := <-got; !errors.Is(err, errNotHere) {
			t.Errorf("%v", err)
		}
	})
}
