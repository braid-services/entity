package entity_test

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/entity"
)

// Nodes crash, are cut off, stop and come back at random, voters among
// them, while others call. No key ever has two entities (the world checks
// it), no total that was answered is lost, and once all is well again every
// key answers. ENTITY_SEEDS says how many runs, 12 by default.
func TestChurn(t *testing.T) {
	seeds, _ := strconv.Atoi(os.Getenv("ENTITY_SEEDS"))
	for seed := range uint64(cmp.Or(seeds, 12)) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { churn(t, rand.New(rand.NewPCG(seed, 0))) })
		})
	}
}

func churn(t *testing.T, r *rand.Rand) {
	hosts := []string{"a", "b", "c", "v1"} // v1 votes and hosts
	w := newWorld(t, "a", "b", "c", "web")
	w.idle, w.ending = 20*time.Second, 500*time.Millisecond
	w.opts = []entity.Option{entity.WithLease(4 * time.Second), entity.WithShards(16)}
	w.voting()
	kinds, down := map[string]*entity.Kind[number]{}, map[string]bool{}
	for _, h := range hosts {
		kinds[h] = w.host(h)
	}
	web := w.caller("web")
	all := append([]string{"v2", "v3", "web"}, hosts...)

	const keys = 12
	var mu sync.Mutex
	answered := map[string]int64{}
	ctx, quit := context.WithCancel(t.Context())
	var callers sync.WaitGroup
	for i := range keys {
		callers.Go(func() {
			for ctx.Err() == nil {
				if got, err := w.add(web, "web", key(i), 1, 3*time.Second); err == nil {
					mu.Lock()
					answered[key(i)] = max(answered[key(i)], got)
					mu.Unlock()
				}
				time.Sleep(50 * time.Millisecond)
			}
		})
	}

	start := func(node string) {
		w.Restart(node)
		if _, ok := w.stores[node]; ok {
			w.vote(node)
		}
		if _, ok := kinds[node]; ok {
			kinds[node] = w.host(node)
		}
		down[node] = false
	}
	for range 25 {
		node, other := all[r.IntN(len(all))], all[r.IntN(len(all))]
		switch op := r.IntN(6); {
		case node == "web":
		case down[node]:
			start(node)
		case op == 0:
			w.Kill(node)
			down[node] = true
		case op == 1:
			w.Stop(node)
			down[node] = true
		case op == 2 && kinds[node] != nil:
			if err := kinds[node].Stop(t.Context()); err != nil {
				t.Error(err)
			}
			kinds[node] = w.host(node)
		case op == 3 && node != other:
			w.Heal(node, other)
		case node != other:
			w.Partition(node, other)
		}
		time.Sleep(time.Duration(r.IntN(4000)) * time.Millisecond)
	}
	for _, a := range all {
		if down[a] {
			start(a)
		}
		for _, b := range all {
			if a < b {
				w.Heal(a, b)
			}
		}
	}
	time.Sleep(10 * time.Second)
	quit()
	callers.Wait()
	for i := range keys {
		got, err := w.add(web, "web", key(i), 0, 2*time.Second)
		if err != nil || got < answered[key(i)] {
			t.Errorf("%s: %d, %v; %d was answered", key(i), got, err, answered[key(i)])
		}
	}
	if len(answered) < keys {
		t.Errorf("only %d of %d keys ever answered", len(answered), keys)
	}
}
