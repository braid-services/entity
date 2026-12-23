package entity_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/entity"
	"braid.services/leader"
	"braid.services/proc"
)

// inWorld runs f in a world of a fake clock.
func inWorld(t *testing.T, nodes []string, f func(w *world)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) { f(newWorld(t, nodes...)) })
}

func key(i int) string { return fmt.Sprintf("key-%d", i) }

// Whoever calls a key, from whichever node, reaches the one entity it has,
// while the hosts join and keys move between them.
func TestOneEntityPerKey(t *testing.T) {
	inWorld(t, []string{"a", "b", "c", "web"}, func(w *world) {
		w.voting()
		kinds := map[string]*entity.Kind[number]{"a": w.host("a"), "b": w.host("b"), "c": w.host("c"), "web": w.caller("web")}
		var answered [40]atomic.Int64
		var wg sync.WaitGroup
		for node, k := range kinds {
			for i := range answered {
				wg.Go(func() {
					switch _, err := w.add(k, node, key(i), 1, 30*time.Second); {
					case err == nil:
						answered[i].Add(1)
					case !errors.Is(err, proc.ErrNoProc):
						t.Errorf("%s from %s: %v", key(i), node, err)
					}
				})
			}
		}
		wg.Wait()
		time.Sleep(5 * time.Second)
		for i := range answered {
			// One whose key has moved since ended, and starts again now.
			on, starts := w.where(key(i)), w.started(key(i))
			if on == "" {
				if starts > 0 && w.ended(key(i)) != entity.ReasonMoved {
					t.Errorf("%s ended for %q", key(i), w.ended(key(i)))
				}
				starts++
			}
			got, err := w.add(kinds["web"], "web", key(i), 0, time.Second)
			if err != nil || got < answered[i].Load() || got > int64(len(kinds)) {
				t.Errorf("%s: %d, %v; %d calls were answered", key(i), got, err, answered[i].Load())
			}
			if n := w.started(key(i)); n != starts || on != "" && w.where(key(i)) != on {
				t.Errorf("%s ran on %q, and then on %q; started %d times, not %d", key(i), on, w.where(key(i)), n, starts)
			}
		}
	})
}

// Keys are spread over the nodes, and a node that joins takes its share,
// with the state the entities saved.
func TestJoin(t *testing.T) {
	inWorld(t, []string{"a", "b", "c"}, func(w *world) {
		w.voting()
		a := w.host("a")
		w.host("b")
		time.Sleep(5 * time.Second)
		for i := range 300 {
			w.mustAdd(a, "a", key(i), int64(i)+1, int64(i)+1)
		}
		if s := w.spread(); s["a"] < 100 || s["b"] < 100 {
			t.Fatalf("300 keys are spread as %v", s)
		}
		w.host("c")
		time.Sleep(5 * time.Second)
		for i := range 300 {
			w.mustAdd(a, "a", key(i), 0, int64(i)+1)
		}
		if s := w.spread(); s["a"] < 60 || s["b"] < 60 || s["c"] < 60 {
			t.Fatalf("300 keys are spread as %v once c joined", s)
		}
	})
}

// An entity nobody sends anything ends, and the next message starts it. One
// that is used does not.
func TestIdle(t *testing.T) {
	inWorld(t, []string{"a", "b"}, func(w *world) {
		w.idle = time.Minute
		w.voting()
		w.host("a")
		b := w.caller("b")
		w.mustAdd(b, "b", "idle", 1, 1)
		for range 30 {
			w.mustAdd(b, "b", "used", 1, int64(w.totals["used"])+1)
			time.Sleep(10 * time.Second)
		}
		if on, why := w.where("idle"), w.ended("idle"); on != "" || why != entity.ReasonIdle {
			t.Errorf("the idle one runs on %q, ended for %q", on, why)
		}
		if n := w.started("used"); n != 1 {
			t.Errorf("the used one started %d times", n)
		}
		w.mustAdd(b, "b", "idle", 1, 2)
		// It counts from the last message, not from when it was looked up.
		time.Sleep(29 * time.Second)
		w.mustAdd(b, "b", "idle", 1, 3)
		time.Sleep(55 * time.Second)
		if n := w.started("idle"); n != 2 || w.where("idle") == "" {
			t.Errorf("55s after a message it runs on %q, started %d times", w.where("idle"), n)
		}
	})
}

func TestNeverIdle(t *testing.T) {
	inWorld(t, []string{"a"}, func(w *world) {
		w.idle = -1
		w.voting()
		a := w.host("a")
		w.mustAdd(a, "a", "k", 1, 1)
		time.Sleep(10 * time.Minute)
		w.mustAdd(a, "a", "k", 1, 2)
		if n := w.started("k"); n != 1 {
			t.Errorf("started %d times", n)
		}
	})
}

// The keys of a node that is lost go to the others once its lease ended,
// and not before. The node, which runs on, has ended its entities by then:
// the world would report two at once.
func TestCutOff(t *testing.T) {
	inWorld(t, []string{"a", "b"}, func(w *world) {
		w.voting()
		a := w.host("a")
		w.host("b")
		time.Sleep(5 * time.Second)
		var onB string
		for i := 0; onB == ""; i++ {
			w.mustAdd(a, "a", key(i), 7, 7)
			if w.where(key(i)) == "b" {
				onB = key(i)
			}
		}
		for _, other := range []string{"v1", "v2", "v3", "a"} {
			w.Partition("b", other)
		}
		start := time.Now()
		w.mustAdd(a, "a", onB, 1, 8)
		if d := time.Since(start); d < 7*time.Second || d > 13*time.Second {
			t.Errorf("%s was out of reach for %v, under a lease of 10s", onB, d)
		}
		if on, why := w.where(onB), w.ended(onB); on != "a" || why != entity.ReasonLost {
			t.Errorf("%s runs on %q, and ended on b for %q", onB, on, why)
		}
		// Back in reach, b hosts its share again.
		for _, other := range []string{"v1", "v2", "v3", "a"} {
			w.Heal("b", other)
		}
		time.Sleep(10 * time.Second)
		for i := range 100 {
			if _, err := w.add(a, "a", key(i), 0, 30*time.Second); err != nil {
				t.Fatal(err)
			}
		}
		if s := w.spread(); s["b"] < 20 {
			t.Errorf("100 keys are spread as %v once b is back", s)
		}
	})
}

// A node that crashed and came back is another host: its old shards wait
// for the lease as any lost node's do.
func TestCrashAndRestart(t *testing.T) {
	inWorld(t, []string{"a", "web"}, func(w *world) {
		w.voting()
		w.host("a")
		web := w.caller("web")
		w.mustAdd(web, "web", "k", 1, 1)
		w.Kill("a")
		w.Restart("a")
		w.host("a")
		w.mustAdd(web, "web", "k", 1, 2)
	})
}

// A node that stops hands its keys over at once.
func TestStop(t *testing.T) {
	inWorld(t, []string{"a", "b"}, func(w *world) {
		w.voting()
		a, b := w.host("a"), w.host("b")
		time.Sleep(5 * time.Second)
		for i := range 50 {
			w.mustAdd(a, "a", key(i), 1, 1)
		}
		if w.spread()["b"] == 0 {
			t.Fatal("b hosts none")
		}
		if err := b.Stop(w.t.Context()); err != nil {
			t.Fatal(err)
		}
		if n := w.spread()["b"]; n != 0 {
			t.Fatalf("b stopped, and runs %d", n)
		}
		start := time.Now()
		for i := range 50 {
			w.mustAdd(a, "a", key(i), 1, 2)
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Errorf("the keys were out of reach for %v", d)
		}
		// b still calls, from nothing but what it asks each time.
		w.mustAdd(b, "b", key(0), 1, 3)
		if err := b.Stop(w.t.Context()); err != nil {
			t.Errorf("stopped again: %v", err)
		}
	})
}

// A node stopped without Stop hands over too, as its processes end.
func TestNodeStops(t *testing.T) {
	inWorld(t, []string{"a", "b"}, func(w *world) {
		w.voting()
		a := w.host("a")
		w.host("b")
		time.Sleep(5 * time.Second)
		for i := range 50 {
			w.mustAdd(a, "a", key(i), 1, 1)
		}
		w.Stop("b")
		start := time.Now()
		for i := range 50 {
			w.mustAdd(a, "a", key(i), 1, 2)
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Errorf("the keys were out of reach for %v", d)
		}
	})
}

// Entities run on, and take messages, while the coordinator moves to
// another node, and while there is none for less than a lease's three
// quarters.
func TestCoordinatorMoves(t *testing.T) {
	inWorld(t, []string{"a", "b"}, func(w *world) {
		w.voting()
		a := w.host("a")
		w.host("b")
		time.Sleep(5 * time.Second)
		for i := range 50 {
			w.mustAdd(a, "a", key(i), 1, 1)
		}
		for round := range int64(3) {
			l := w.leads()
			w.Kill(l)
			for i := range 50 {
				if got, err := w.add(a, "a", key(i), 1, 100*time.Millisecond); err != nil || got != round+2 {
					t.Fatalf("%s, with no coordinator: %d, %v", key(i), got, err)
				}
			}
			time.Sleep(3 * time.Second)
			w.Restart(l)
			w.vote(l)
			time.Sleep(20 * time.Second)
		}
		for i := range 50 {
			if n := w.started(key(i)); n != 1 {
				t.Errorf("%s started %d times", key(i), n)
			}
		}
	})
}

// With no majority of the voters, every entity ends, and they come back
// with it.
func TestNoCoordinator(t *testing.T) {
	inWorld(t, []string{"a"}, func(w *world) {
		w.voting()
		a := w.host("a")
		w.mustAdd(a, "a", "k", 1, 1)
		w.Kill("v1")
		w.Kill("v2")
		time.Sleep(15 * time.Second)
		if on, why := w.where("k"), w.ended("k"); on != "" || why != entity.ReasonLost {
			t.Errorf("k runs on %q, and ended for %q", on, why)
		}
		if _, err := w.add(a, "a", "k", 1, time.Second); !errors.Is(err, entity.ErrNoHost) || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("a call with no coordinator: %v", err)
		}
		w.Restart("v1")
		w.vote("v1")
		w.mustAdd(a, "a", "k", 1, 2)
	})
}

// An entity that fails is gone until the next message for its key.
func TestEntityFails(t *testing.T) {
	inWorld(t, []string{"a", "b"}, func(w *world) {
		w.voting()
		w.host("a")
		b := w.caller("b")
		w.mustAdd(b, "b", "k", 5, 5)
		if err := b.Send(w.t.Context(), w.Node("b"), "k", wrapperspb.Int64(fail)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if on := w.where("k"); on != "" {
			t.Fatalf("it runs on %s", on)
		}
		w.mustAdd(b, "b", "k", 1, 6)
	})
}

// A coordinator that no majority hears any more, and that a host still
// reaches, gives nothing away: the host has shards once another leads.
func TestNotKept(t *testing.T) {
	inWorld(t, []string{"a"}, func(w *world) {
		w.voting()
		old := w.leads()
		for _, v := range w.cluster.Voters {
			if v != old {
				w.Partition(old, v)
			}
		}
		a := w.host("a")
		for range 1000 {
			if m := w.inspected("a", "entity.host/counter"); !strings.HasPrefix(m["shards"], "0 of ") {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if now := w.leads(); now == old {
			t.Errorf("a was given shards by %s, which no majority heard", now)
		}
		w.mustAdd(a, "a", "k", 1, 1)
	})
}

// An entity that does not end when told to holds up its key for a lease
// more, and no longer. What it writes from then on is told by its fence.
func TestEntityStuck(t *testing.T) {
	inWorld(t, []string{"a", "b"}, func(w *world) {
		w.voting()
		a := w.host("a")
		b := w.caller("b")
		for i := range 20 {
			w.mustAdd(b, "b", key(i), 1, 1)
			if err := b.Send(w.t.Context(), w.Node("b"), key(i), wrapperspb.Int64(stuck)); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Stop(w.t.Context()); err != nil {
			t.Fatal(err)
		}
		w.overlap = true
		b = w.host("b")
		time.Sleep(5 * time.Second)
		w.mu.Lock()
		on := len(w.runs)
		w.mu.Unlock()
		if on != 20 {
			t.Fatalf("%d of 20 run, none of which ended", on)
		}
		time.Sleep(10 * time.Second)
		for i := range 20 {
			w.mustAdd(a, "a", key(i), 1, 2)
		}
		if w.spread()["b"] == 0 {
			t.Error("b hosts none of the keys")
		}
		close(w.release)
		synctest.Wait()
		_ = b
	})
}

// A process may be the caller, and Addr is what it monitors.
func TestAddr(t *testing.T) {
	inWorld(t, []string{"a", "b"}, func(w *world) {
		w.idle = time.Minute
		w.voting()
		w.host("a")
		b := w.caller("b")
		down := make(chan proc.Down, 1)
		_, err := w.Node("b").Spawn(func(p *proc.Process[number]) error {
			addr, err := b.Addr(p.Context(), p, "k")
			if err != nil {
				return err
			}
			if addr.PID().Node != "a" {
				t.Errorf("k is on %s", addr.PID().Node)
			}
			p.Monitor(addr)
			m, err := p.Receive()
			if err == nil {
				down <- *m.Down
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if d := <-down; d.Reason != entity.ReasonIdle {
			t.Errorf("it ended for %q", d.Reason)
		}
	})
}

func TestRefuses(t *testing.T) {
	inWorld(t, []string{"a"}, func(w *world) {
		w.voting()
		a := w.host("a")
		for _, k := range []string{"", "\xff"} {
			if _, err := w.add(a, "a", k, 1, time.Second); err == nil || errors.Is(err, entity.ErrNoHost) {
				t.Errorf("key %q: %v", k, err)
			}
		}
		// A name longer than proc takes is the host's last word.
		if _, err := w.add(a, "a", strings.Repeat("k", 1<<15), 1, 30*time.Second); err == nil || errors.Is(err, entity.ErrNoHost) {
			t.Errorf("a key of 32 KiB: %v", err)
		}
		good := w.config()
		if _, err := entity.Start(w.Node("a"), good); !errors.Is(err, proc.ErrNameTaken) {
			t.Errorf("a kind started twice: %v", err)
		}
		for what, break_ := range map[string]func(c *entity.Config[number]){
			"no name":    func(c *entity.Config[number]) { c.Name = "" },
			"a slash":    func(c *entity.Config[number]) { c.Name = "a/b" },
			"no cluster": func(c *entity.Config[number]) { c.Cluster = leader.Cluster{} },
		} {
			c := w.config()
			break_(&c)
			if _, err := entity.Start(w.Node("a"), c); err == nil {
				t.Errorf("%s: no error", what)
			}
		}
		for what, f := range map[string]func(){
			"a short lease":   func() { entity.WithLease(time.Second) },
			"no shards":       func() { entity.WithShards(0) },
			"too many shards": func() { entity.WithShards(5000) },
		} {
			func() {
				defer func() {
					if recover() == nil {
						t.Errorf("%s: no panic", what)
					}
				}()
				f()
			}()
		}
	})
}
