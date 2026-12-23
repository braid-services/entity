package entity_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"braid.services/entity"
	"braid.services/proc"
)

// inspected is what a console is shown of the process called name on node.
func (w *world) inspected(node, name string) map[string]string {
	w.t.Helper()
	n := w.Node(node)
	pid, ok := n.Whereis(name)
	if !ok {
		w.t.Fatalf("%s runs no %s", node, name)
	}
	m, err := n.Inspect(w.t.Context(), pid)
	if err != nil {
		w.t.Fatal(err)
	}
	return m
}

func TestInspect(t *testing.T) {
	inWorld(t, []string{"a", "b"}, func(w *world) {
		w.opts = []entity.Option{entity.WithShards(9)}
		w.voting()
		a := w.host("a")
		w.host("b")
		time.Sleep(10 * time.Second) // for both to have their share
		w.mustAdd(a, "a", "k", 1, 1)

		m := w.inspected(w.leads(), "entity.coordinator/test")
		if has := m["counter: a"] + m["counter: b"]; m["counter: shards"] != "9, 0 free, 0 moving" || has != "45" && has != "54" {
			t.Errorf("the coordinator shows %v", m)
		}
		m = w.inspected(w.where("k"), "entity.host/counter")
		if lease, err := time.ParseDuration(m["lease"]); err != nil || lease <= 0 || lease > 7500*time.Millisecond {
			t.Errorf("a host's lease is %q", m["lease"])
		}
		if m["kind"] != "counter" || m["entities"] != "1" || !strings.HasSuffix(m["shards"], " of 9") {
			t.Errorf("a host shows %v", m)
		}
	})
}

// What entity's processes are sent by mistake is refused or dropped, and
// they go on.
func TestStrangeMessages(t *testing.T) {
	inWorld(t, []string{"a"}, func(w *world) {
		w.voting()
		a := w.host("a")
		w.mustAdd(a, "a", "k", 1, 1)
		n := w.Node("a")
		for on, name := range map[string]string{
			w.leads(): "entity.coordinator/test",
			"a":       "entity.host/counter",
		} {
			addr := proc.Named[proto.Message](on, name)
			if _, err := addr.Call[proto.Message](w.t.Context(), n, &emptypb.Empty{}); err == nil {
				t.Errorf("%s answered a call it does not know", name)
			}
			if err := addr.Send(w.t.Context(), n, &emptypb.Empty{}); err != nil {
				t.Error(err)
			}
		}
		watcher := proc.Named[proto.Message]("a", "entity.watcher/counter")
		if _, err := watcher.Call[proto.Message](w.t.Context(), n, &emptypb.Empty{}); err == nil {
			t.Error("the watcher answered a call it does not know")
		}
		w.mustAdd(a, "a", "k", 1, 2)
		if n := w.started("k"); n != 1 {
			t.Errorf("k started %d times", n)
		}
	})
}

// Stop returns once ctx ends, for all that an entity does not end.
func TestStopGivesUp(t *testing.T) {
	inWorld(t, []string{"a"}, func(w *world) {
		w.voting()
		a := w.host("a")
		w.ending = 3 * time.Second
		w.mustAdd(a, "a", "k", 1, 1)
		ctx, cancel := context.WithTimeout(w.t.Context(), time.Second)
		defer cancel()
		if err := a.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Stop: %v", err)
		}
		if err := a.Stop(w.t.Context()); err != nil {
			t.Errorf("Stop again: %v", err)
		}
		if on := w.where("k"); on != "" {
			t.Errorf("k runs on %s once Stop returned", on)
		}
	})
}

// A process function that takes the name of an entity keeps it from
// starting, for as long as it runs.
func TestNameTaken(t *testing.T) {
	inWorld(t, []string{"a"}, func(w *world) {
		w.voting()
		a := w.host("a")
		n := w.Node("a")
		addr, err := n.Spawn(func(p *proc.Process[number]) error {
			_, err := p.Receive()
			return err
		}, proc.WithName("counter/k"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.add(a, "a", "k", 1, 5*time.Second); !errors.Is(err, entity.ErrNoHost) {
			t.Errorf("called while its name is taken: %v", err)
		}
		if err := n.Exit(w.t.Context(), addr, "enough"); err != nil {
			t.Fatal(err)
		}
		w.mustAdd(a, "a", "k", 1, 1)
	})
}
