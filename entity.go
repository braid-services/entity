package entity

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"braid.services/actor"
	"braid.services/leader"
	"braid.services/proc"

	entityv1 "braid.services/entity/proto/braid/entity/v1"
)

// ErrNoHost is the error of a call or send whose ctx ended before a node
// that hosts the key was found: none hosts the kind, the one that did is
// lost and its lease has yet to end, or no coordinator answers.
var ErrNoHost = errors.New("entity: no node that hosts the key was found")

const defaultIdle = 2 * time.Minute

// Entity is what one is started as.
type Entity struct {
	Key string
	// Fence grows each time the key goes to another node. Two entities of a
	// key can run at once only if one's node was paused, or the entity did
	// not end when told to. Have what they write to refuse a write whose
	// Fence is lower than the highest it has seen for the key.
	Fence uint64
}

// Config is a kind of entity, and a node's part in it. M is the type of
// message its entities take: proto.Message for several.
type Config[M proto.Message] struct {
	// Name is the kind's name, the same on every node, without a "/".
	// Required.
	Name string
	// Cluster runs the Coordinator. Required.
	Cluster leader.Cluster
	// New builds the process function of an entity, on the entity's own
	// process, each time it starts: actor.Run of a handler whose Init loads
	// its state, say. A node without it calls entities, and hosts none.
	New func(Entity) func(*proc.Process[M]) error
	// Idle is how long an entity that nobody sends anything runs on. It must
	// have saved its state by then. Default 2 minutes; negative for ever.
	Idle time.Duration
	// Options are for each entity's process: proc.WithMailboxLimit, say. A
	// proc.WithName among them is overridden.
	Options []proc.SpawnOption
}

// Kind is a node's way to the entities of one kind.
type Kind[M proto.Message] struct {
	cfg    Config[M]
	node   *proc.Node
	idle   time.Duration
	sup    proc.PID
	askFor atomic.Int64 // how long a renewal may take: a time.Duration

	routes atomic.Pointer[routes] // as the coordinator last said
	mu     sync.Mutex
	asking *question // the one on its way to the coordinator

	known   sync.Map // by key: a *known[M]
	watcher string   // the name of the entityWatcher
}

// known is an entity that was opened, for as long as it is sure to outlast
// being idle.
type known[M proto.Message] struct {
	addr  proc.Addr[M]
	until time.Time
}

// Start has node n call the entities of cfg's kind, and host its share of
// them if cfg.New is set. It returns at once: the node hosts entities once
// the coordinator has heard of it. A node starts a kind once;
// proc.ErrNameTaken says it hosts it already.
func Start[M proto.Message](n *proc.Node, cfg Config[M]) (*Kind[M], error) {
	switch {
	case cfg.Name == "" || strings.Contains(cfg.Name, "/") || !utf8.ValidString(cfg.Name):
		return nil, fmt.Errorf("entity: Config.Name must be a name without a slash: %q", cfg.Name)
	case cfg.Cluster.Name == "" || len(cfg.Cluster.Voters) == 0:
		return nil, errors.New("entity: Config.Cluster is required")
	}
	k := &Kind[M]{cfg: cfg, node: n, idle: cmp.Or(cfg.Idle, defaultIdle), watcher: "entity.watcher/" + cfg.Name}
	k.askFor.Store(int64(firstAsk))
	children := []actor.ChildSpec{
		actor.Child(k.watcher, func() *entityWatcher[M] { return &entityWatcher[M]{k: k} }, proc.WithLabel("entity.watcher")),
	}
	if cfg.New != nil {
		var h *entityHost[M] // the running one, which Inspect reads on its goroutine
		children = append(children, actor.Child("entity.host/"+cfg.Name, func() *entityHost[M] {
			h = &entityHost[M]{k: k}
			return h
		}, proc.WithLabel("entity.host"), proc.WithInspect(func() map[string]string { return h.inspect() })).
			WithShutdown(actor.Infinity)) // Terminate has a limit of its own
	}
	sup, err := actor.Supervise(n, actor.Spec{Children: children}, proc.WithLabel("entity.supervisor"))
	if err != nil {
		return nil, fmt.Errorf("entity: %s: %w", cfg.Name, err)
	}
	k.sup = sup
	return k, nil
}

// Stop ends the node's part in the kind: its entities end, and their keys
// go to other nodes at once, rather than after a lease. Call it before the
// node stops, and before leader's Cluster.Resign if the node votes too.
func (k *Kind[M]) Stop(ctx context.Context) error {
	if err := k.node.Exit(ctx, k.sup, proc.ReasonShutdown); err != nil {
		return err
	}
	if _, err := k.node.Wait(ctx, k.sup); err != nil && !errors.Is(err, proc.ErrNoProc) {
		return err
	}
	return nil
}

// Call calls the entity of key with req, wherever it runs, and starts it if
// none does. from is who calls: the node k was started on, or a process of
// it from inside its handler.
//
// It waits for a node to host the key for as long as ctx allows, and then
// fails with ErrNoHost, joined with the last error met and ctx's cause. A
// call that may have reached the entity is not repeated, as delivery is at
// most once: one the entity ended without answering, as it does when its key
// moves, fails with proc.ErrNoProc, and one whose link broke with a
// *proc.LinkError. The caller decides whether the request is safe to repeat.
// Once the node has stopped it fails with proc.ErrNodeStopped.
func (k *Kind[M]) Call[R proto.Message](ctx context.Context, from proc.Caller, key string, req M) (R, error) {
	var resp R
	err := k.reach(ctx, from, key, func(a proc.Addr[M]) (err error) {
		resp, err = a.Call[R](ctx, from, req)
		return err
	})
	return resp, err
}

// Send sends msg to the entity of key as Call calls it, waiting for a node
// to host the key, but not for the entity to handle msg: nil says that it
// was sent. Messages of one sender to one key arrive in order, those that
// do.
func (k *Kind[M]) Send(ctx context.Context, from proc.Caller, key string, msg M) error {
	return k.reach(ctx, from, key, func(a proc.Addr[M]) error { return a.Send(ctx, from, msg) })
}

// Addr is the process of key's entity, started if none runs: to monitor, or
// to know its node. It is for use at once, as the entity may end once idle:
// Call and Send follow the key.
func (k *Kind[M]) Addr(ctx context.Context, from proc.Caller, key string) (proc.Addr[M], error) {
	var addr proc.Addr[M]
	err := k.reach(ctx, from, key, func(a proc.Addr[M]) error {
		addr = a
		return nil
	})
	return addr, err
}

const (
	// openTimeout bounds one request to a host, which answers at once, and
	// one question to the coordinator, so that one gone silent is given up.
	openTimeout = 2 * time.Second
	firstWait   = 10 * time.Millisecond
	longestWait = 500 * time.Millisecond
)

// reach has do use the entity's address, and looks for the entity again for
// as long as do's message never left this node.
func (k *Kind[M]) reach(ctx context.Context, from proc.Caller, key string, do func(proc.Addr[M]) error) error {
	if key == "" || !utf8.ValidString(key) {
		return fmt.Errorf("entity: a key must be UTF-8 and not empty: %q", key)
	}
	for wait := firstWait; ; {
		r := k.routes.Load()
		addr, err := k.open(ctx, from, key, r)
		if err == nil {
			if err = do(addr); err == nil || answered(err) {
				return err
			}
			// Its node may be gone, with nothing to say so.
			k.known.Delete(key)
			if !unsent(err) {
				return err
			}
		} else if answered(err) && !errors.Is(err, errNotHere) {
			return err // asking again would not change it
		}
		if next, lookErr := k.look(ctx, r); lookErr != nil {
			err = errors.Join(err, lookErr)
		} else if owner := next.owner(key); !owner.IsZero() && owner != r.owner(key) {
			continue // to a host not asked yet
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return errors.Join(ErrNoHost, err, context.Cause(ctx))
		case <-k.node.Stopped():
			t.Stop()
			return proc.ErrNodeStopped
		case <-t.C:
		}
		wait = min(2*wait, longestWait)
	}
}

// open is the address of key's entity: the known one, or the one its host
// says, which r has.
func (k *Kind[M]) open(ctx context.Context, from proc.Caller, key string, r *routes) (proc.Addr[M], error) {
	now := time.Now()
	if v, ok := k.known.Load(key); ok && now.Before(v.(*known[M]).until) {
		return v.(*known[M]).addr, nil
	}
	owner := r.owner(key)
	if owner.IsZero() {
		return proc.Addr[M]{}, errNotHere
	}
	ctx, cancel := context.WithTimeout(ctx, openTimeout)
	defer cancel()
	o, err := proc.AddrOf[proto.Message](owner).Call[*entityv1.Opened](ctx, from, &entityv1.Open{Key: key})
	if err != nil {
		return proc.Addr[M]{}, err
	}
	addr := proc.AddrOf[M](proc.PIDFromProto(o.GetEntity()))
	// Once it ends, it is known no more: the watcher sees to it, and may
	// first have to wait for another entity's node, which this does not.
	if watcher, ok := k.node.Whereis(k.watcher); ok {
		k.known.Store(key, &known[M]{addr: addr, until: now.Add(o.GetKeep().AsDuration())})
		_ = proc.AddrOf[proto.Message](watcher).Send(ctx, k.node, &entityv1.Watch{Key: key, Entity: o.GetEntity()})
	}
	return addr, nil
}

// question is one to the coordinator of who hosts what. It is no caller's
// own: one that gives up leaves it to the others, and its answer to the next.
type question struct {
	answered chan struct{} // closed once the rest is set
	routes   *routes
	err      error
}

// look asks the coordinator who hosts what, unless it has said so since r.
func (k *Kind[M]) look(ctx context.Context, r *routes) (*routes, error) {
	k.mu.Lock()
	if now := k.routes.Load(); now != r {
		k.mu.Unlock()
		return now, nil
	}
	q := k.asking
	if q == nil {
		q = &question{answered: make(chan struct{}), routes: r}
		k.asking = q
		go k.ask(q)
	}
	k.mu.Unlock()
	select {
	case <-q.answered:
		return q.routes, q.err
	case <-ctx.Done():
	case <-k.node.Stopped():
	}
	return r, nil
}

func (k *Kind[M]) ask(q *question) {
	ctx, cancel := context.WithTimeout(context.Background(), openTimeout)
	defer cancel()
	go func() {
		select {
		case <-k.node.Stopped():
			cancel()
		case <-ctx.Done():
		}
	}()
	t, err := k.cfg.Cluster.Call[*entityv1.Kind](ctx, k.node, coordinatorName(k.cfg.Cluster), &entityv1.Look{Kind: k.cfg.Name})
	k.mu.Lock()
	defer k.mu.Unlock()
	if q.err = err; err == nil {
		q.routes = &routes{owners: make([]proc.PID, len(t.GetOwners()))}
		for i, place := range t.GetOwners() {
			if place > 0 {
				q.routes.owners[i] = proc.PIDFromProto(t.GetHosts()[place-1])
			}
		}
		k.routes.Store(q.routes)
	}
	k.asking = nil
	close(q.answered)
}

// keep is how long an entity that was opened is sure not to end for being
// idle: half of Idle, which leaves a message the other half to arrive.
func (k *Kind[M]) keep() time.Duration {
	if k.idle < 0 {
		return defaultIdle
	}
	return k.idle / 2
}

// routes is the host of each shard, zero for none.
type routes struct{ owners []proc.PID }

func (r *routes) owner(key string) proc.PID {
	if r == nil || len(r.owners) == 0 {
		return proc.PID{}
	}
	return r.owners[shardOf(key, len(r.owners))]
}

// shardOf is the shard of key, the same on every node and in every version.
func shardOf(key string, shards int) uint32 {
	if shards == 0 {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return uint32(h.Sum64() % uint64(shards))
}

// answered reports whether err is what the process that was called said.
func answered(err error) bool {
	_, ok := errors.AsType[*proc.RemoteError](err)
	return ok
}

// unsent reports whether err says that a message never left this node, so
// that sending it again cannot deliver it twice.
func unsent(err error) bool {
	le, ok := errors.AsType[*proc.LinkError](err)
	return ok && le.Unsent
}

// entityWatcher is the process that has a node forget the entities it knows
// as they end.
type entityWatcher[M proto.Message] struct {
	k       *Kind[M]
	self    *proc.Process[proto.Message]
	timer   *time.Timer
	watched map[proc.PID]watched
}

type watched struct {
	ref proc.Ref
	key string
}

// Init forgets what a watcher before this one watched.
func (w *entityWatcher[M]) Init(ctx context.Context) error {
	w.k.known.Clear()
	w.self, w.watched = proc.Self(ctx), map[proc.PID]watched{}
	w.timer = tick(w.self, w.k.keep())
	return nil
}

func (w *entityWatcher[M]) Terminate(context.Context, error) {
	w.timer.Stop()
	w.k.known.Clear()
}

func (w *entityWatcher[M]) HandleMessage(ctx context.Context, msg proto.Message) error {
	switch m := msg.(type) {
	case *entityv1.Tick:
		w.sweep(time.Now())
		w.timer.Reset(w.k.keep())
	case *entityv1.Watch:
		pid := proc.PIDFromProto(m.GetEntity())
		if _, ok := w.watched[pid]; !ok {
			w.watched[pid] = watched{w.self.Monitor(pid), m.GetKey()}
		}
	default:
		actor.Log(ctx).Warn("entity: the watcher dropped a message", "from", proc.Sender(ctx), "type", proto.MessageName(msg))
	}
	return nil
}

// sweep lets go of the entities not asked for lately.
func (w *entityWatcher[M]) sweep(now time.Time) {
	for pid, e := range w.watched {
		if v, ok := w.k.known.Load(e.key); ok && v.(*known[M]).addr.PID() == pid && now.Before(v.(*known[M]).until) {
			continue
		}
		w.self.Demonitor(e.ref)
		w.forget(pid)
	}
}

func (w *entityWatcher[M]) HandleDown(_ context.Context, d proc.Down) error {
	w.forget(d.PID)
	return nil
}

func (w *entityWatcher[M]) forget(pid proc.PID) {
	key := w.watched[pid].key
	delete(w.watched, pid)
	if v, ok := w.k.known.Load(key); ok && v.(*known[M]).addr.PID() == pid {
		w.k.known.CompareAndDelete(key, v)
	}
}
