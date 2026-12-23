package entity_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/entity"
	entityv1 "braid.services/entity/proto/braid/entity/v1"
	"braid.services/proc"
)

// on is a key that node hosts, called from web.
func (w *world) on(web *entity.Kind[number], node string) string {
	w.t.Helper()
	for i := range 200 {
		w.mustAdd(web, "web", key(i), 1, 1)
		if w.where(key(i)) == node {
			return key(i)
		}
	}
	w.t.Fatalf("%s hosts no key", node)
	return ""
}

// A host that goes silent, with no link broken, is given up within a lease
// and a little: by callers who wait no longer than a second each, and by
// those who only send.
func TestSilentHost(t *testing.T) {
	inWorld(t, []string{"a", "b", "web"}, func(w *world) {
		w.idle = time.Hour
		w.voting()
		w.host("a")
		w.host("b")
		web := w.caller("web")
		time.Sleep(10 * time.Second)
		k := w.on(web, "b")
		w.silence("b")
		silent := time.Now()
		for {
			if got, err := w.add(web, "web", k, 1, time.Second); err == nil {
				if got != 2 || w.where(k) != "a" {
					t.Errorf("%s on %s: %d", k, w.where(k), got)
				}
				break
			}
			if time.Since(silent) > 15*time.Second {
				t.Fatal("15s after its host went silent a key is out of reach")
			}
		}
	})
	inWorld(t, []string{"a", "b", "web"}, func(w *world) {
		w.idle = time.Hour
		w.voting()
		w.host("a")
		w.host("b")
		web := w.caller("web")
		time.Sleep(10 * time.Second)
		k := w.on(web, "b")
		w.silence("b")
		for silent := time.Now(); w.where(k) != "a"; time.Sleep(100 * time.Millisecond) {
			if time.Since(silent) > 15*time.Second {
				t.Fatal("15s after its host went silent a key takes no message")
			}
			ctx, cancel := context.WithTimeout(w.t.Context(), time.Second)
			_ = web.Send(ctx, w.Node("web"), k, wrapperspb.Int64(1))
			cancel()
		}
	})
}

// A coordinator that goes silent holds up its callers no longer than it
// takes to find the next.
func TestSilentCoordinator(t *testing.T) {
	inWorld(t, []string{"a", "web"}, func(w *world) {
		w.voting()
		w.host("a")
		web := w.caller("web")
		time.Sleep(5 * time.Second)
		leads := w.leads()
		if _, err := w.cluster.Status(w.t.Context(), w.Node("web"), leads); err != nil {
			t.Fatal(err) // it is for the link, which stays up
		}
		w.silence(leads)
		silent := time.Now()
		w.mustAdd(web, "web", "k", 1, 1)
		if d := time.Since(silent); d > 5*time.Second {
			t.Errorf("a first call took %v", d)
		}
	})
}

// A peer that cannot be watched holds up no call to another.
func TestSilentPeerWatched(t *testing.T) {
	inWorld(t, []string{"a", "b", "web"}, func(w *world) {
		w.voting()
		w.host("a")
		web := w.caller("web")
		time.Sleep(5 * time.Second)
		w.silence("b")
		gone := w.Node("b").PID()
		gone.ID = 99
		watcher := proc.Named[proto.Message]("web", "entity.watcher/counter")
		if err := watcher.Send(w.t.Context(), w.Node("web"), &entityv1.Watch{Key: "x", Entity: gone.Proto()}); err != nil {
			t.Fatal(err)
		}
		if got, err := w.add(web, "web", "k", 1, time.Second); err != nil || got != 1 {
			t.Errorf("%d, %v", got, err)
		}
		// Nor does an entity whose end the watcher has yet to hear of fail
		// more than the one call that finds out.
		if err := web.Send(w.t.Context(), w.Node("web"), "k", wrapperspb.Int64(fail)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
		if _, err := w.add(web, "web", "k", 1, time.Second); !errors.Is(err, proc.ErrNoProc) {
			t.Errorf("a call to an entity that ended: %v", err)
		}
		if got, err := w.add(web, "web", "k", 1, time.Second); err != nil || got != 2 {
			t.Errorf("the call after it: %d, %v", got, err)
		}
	})
}

// A call from a node that has stopped fails at once.
func TestCallerStopped(t *testing.T) {
	inWorld(t, []string{"a", "web"}, func(w *world) {
		w.voting()
		w.host("a")
		web, n := w.caller("web"), w.Node("web")
		w.mustAdd(web, "web", "k", 1, 1)
		waits := make(chan error, 1)
		go func() {
			w.silence("a") // so that this one waits as the node stops
			waits <- web.Send(context.Background(), n, "other", wrapperspb.Int64(1))
		}()
		time.Sleep(100 * time.Millisecond)
		w.Stop("web")
		stopped := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if _, err := web.Call[number](ctx, n, "k", wrapperspb.Int64(1)); !errors.Is(err, proc.ErrNodeStopped) {
			t.Errorf("a call: %v", err)
		}
		select {
		case err := <-waits:
			if err == nil {
				t.Error("a send that waited says it was sent")
			}
		case <-ctx.Done():
			t.Error("a send that waited goes on")
		}
		if d := time.Since(stopped); d > 3*time.Second {
			t.Errorf("they failed %v after the node stopped", d)
		}
	})
}
