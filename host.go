package entity

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"braid.services/actor"
	"braid.services/proc"

	entityv1 "braid.services/entity/proto/braid/entity/v1"
)

// Why an entity is told to end, as its Terminate or its watchers see it.
const (
	// ReasonIdle: nobody sent it anything for Config.Idle. The next message
	// for its key starts it again.
	ReasonIdle = "idle"
	// ReasonMoved: another node is to host its key.
	ReasonMoved = "moved"
	// ReasonLost: its node has not reached the coordinator for three quarters
	// of a lease. Another node hosts its key soon.
	ReasonLost = "lease lost"
)

// errNotHere is a host's answer for a key that it does not host, or not
// yet or no more: the caller looks again.
var errNotHere = errors.New("entity: not on this node now")

const (
	// firstAsk bounds a renewal before the host knows the lease.
	firstAsk = 2 * time.Second
	// askAgain is the pause after a renewal that failed.
	askAgain = 250 * time.Millisecond
	// lastWord bounds the renewal by which a host leaves.
	lastWord = time.Second
)

// entityHost is the process that runs a kind's entities on a node, while
// the coordinator says they are this node's.
type entityHost[M proto.Message] struct {
	k       *Kind[M]
	self    *proc.Process[proto.Message]
	timer   *time.Timer
	renewer proc.Addr[*entityv1.Renew]

	number  uint64    // of the last Renew
	asked   time.Time // when it was sent
	waiting bool      // for what became of it
	again   bool      // renew once it is known
	renewAt time.Time
	failing bool   // the last renewal failed, which was logged
	term    uint64 // of the last grant taken

	lease  time.Duration
	until  time.Time         // when what is served lapses
	shards int               // of the kind
	served map[uint32]uint64 // the epoch of each shard this node has

	entities map[string]*running
	keys     map[proc.PID]string
	alive    map[uint32]int // how many entities of a shard have yet to end
	sweepAt  time.Time
}

type running struct {
	pid      proc.PID
	shard    uint32
	epoch    uint64
	active   time.Time // when it was last asked for or seen to work
	received uint64
	stopped  time.Time // when it was told to end, or zero
}

func (h *entityHost[M]) Init(ctx context.Context) error {
	h.self = proc.Self(ctx)
	h.served, h.entities, h.keys, h.alive = map[uint32]uint64{}, map[string]*running{}, map[proc.PID]string{}, map[uint32]int{}
	renewer, err := h.self.Spawn(h.k.renew, proc.WithLabel("entity.renewer"), proc.LinkParent(), proc.LinkChild())
	if err != nil {
		return err
	}
	h.renewer = renewer
	h.timer = tick(h.self, 0)
	return nil
}

func (h *entityHost[M]) HandleCall(ctx context.Context, req proto.Message) (proto.Message, error) {
	r, ok := req.(*entityv1.Open)
	if !ok {
		return nil, fmt.Errorf("entity: a host takes no %s", proto.MessageName(req))
	}
	now := time.Now()
	shard := shardOf(r.GetKey(), h.shards)
	epoch, ok := h.served[shard]
	if !ok || !now.Before(h.until) {
		return nil, errNotHere
	}
	e := h.entities[r.GetKey()]
	if e == nil {
		var err error
		if e, err = h.start(ctx, r.GetKey(), shard, epoch); err != nil {
			return nil, err
		}
	}
	if !e.stopped.IsZero() {
		return nil, errNotHere // until it has ended
	}
	e.active = now
	// No longer than a lease, after which the key may be another node's.
	return &entityv1.Opened{Entity: e.pid.Proto(), Keep: durationpb.New(min(h.k.keep(), h.lease))}, nil
}

func (h *entityHost[M]) start(ctx context.Context, key string, shard uint32, epoch uint64) (*running, error) {
	build, e := h.k.cfg.New, Entity{Key: key, Fence: epoch}
	opts := append([]proc.SpawnOption{proc.WithLabel("entity." + h.k.cfg.Name)}, h.k.cfg.Options...)
	opts = append(opts, proc.WithName(h.k.cfg.Name+"/"+key), proc.LinkParent())
	addr, _, err := h.self.SpawnMonitor(func(p *proc.Process[M]) error { return build(e)(p) }, opts...)
	if errors.Is(err, proc.ErrNameTaken) {
		// One that outlived the host that started it, or was left behind.
		actor.Log(ctx).Warn("entity: another process has the entity's name", "kind", h.k.cfg.Name, "key", key)
		return nil, errNotHere
	}
	if errors.Is(err, proc.ErrNodeStopped) || errors.Is(err, proc.ErrNoProc) {
		return nil, errNotHere // this node, or this process, is about to end
	}
	if err != nil {
		return nil, err
	}
	r := &running{pid: addr.PID(), shard: shard, epoch: epoch}
	h.entities[key], h.keys[r.pid] = r, key
	h.alive[shard]++
	return r, nil
}

func (h *entityHost[M]) HandleMessage(ctx context.Context, msg proto.Message) error {
	now := time.Now()
	switch m := msg.(type) {
	case *entityv1.Tick:
	case *entityv1.Hurry:
		h.again = true
	case *entityv1.Renewed:
		if h.waiting && m.GetNumber() == h.number {
			h.renewed(ctx, m, now)
		}
	default:
		actor.Log(ctx).Warn("entity: a host dropped a message", "from", proc.Sender(ctx), "type", proto.MessageName(msg))
		return nil
	}
	if len(h.served) > 0 && !now.Before(h.until) {
		actor.Log(ctx).Warn("entity: the coordinator is out of reach, so this node ends its entities", "kind", h.k.cfg.Name, "entities", len(h.entities))
		clear(h.served)
		h.stopStrangers(ReasonLost, now)
	}
	h.leaveBehind(ctx, now)
	if !now.Before(h.sweepAt) {
		h.sweep(now)
	}
	if !h.waiting && (h.again || !now.Before(h.renewAt)) {
		if err := h.renew(ctx, now); err != nil {
			return err
		}
	}
	h.arm(now)
	return nil
}

// HandleDown lets go of an entity that has ended.
func (h *entityHost[M]) HandleDown(ctx context.Context, d proc.Down) error {
	key, ok := h.keys[d.PID]
	if !ok {
		return nil
	}
	if d.Reason != proc.ReasonNormal && h.entities[key].stopped.IsZero() {
		actor.Log(ctx).Warn("entity: an entity failed", "kind", h.k.cfg.Name, "key", key, "reason", d.Reason)
	}
	h.forget(key)
	if h.again && !h.waiting {
		h.timer.Reset(0)
	}
	return nil
}

// forget drops an entity. The last of a shard that is not this node's any
// more frees the shard, which the coordinator waits to hear.
func (h *entityHost[M]) forget(key string) {
	e := h.entities[key]
	delete(h.entities, key)
	delete(h.keys, e.pid)
	if h.alive[e.shard]--; h.alive[e.shard] > 0 {
		return
	}
	delete(h.alive, e.shard)
	if _, ok := h.served[e.shard]; !ok {
		h.again = true
	}
}

// arm sets the timer for what comes next.
func (h *entityHost[M]) arm(now time.Time) {
	next := h.sweepAt
	if !h.waiting && h.renewAt.Before(next) {
		next = h.renewAt
	}
	if len(h.served) > 0 && h.until.Before(next) {
		next = h.until
	}
	h.timer.Reset(max(0, next.Sub(now)))
}

// renew asks for the shards again, saying which this node may still have.
func (h *entityHost[M]) renew(ctx context.Context, now time.Time) error {
	holding := make([]uint32, 0, len(h.served))
	for s := range h.served {
		holding = append(holding, s)
	}
	for s := range h.alive {
		if _, ok := h.served[s]; !ok {
			holding = append(holding, s)
		}
	}
	slices.Sort(holding)
	h.number++
	h.asked, h.waiting, h.again = now, true, false
	return h.renewer.Send(ctx, h.self, &entityv1.Renew{
		Kind: h.k.cfg.Name, Host: h.self.PID().Proto(), Number: h.number, Holding: holding, Term: h.term,
	})
}

// renewed takes the answer to the last renewal, whose lease counts from
// when it was asked for.
func (h *entityHost[M]) renewed(ctx context.Context, m *entityv1.Renewed, now time.Time) {
	h.waiting = false
	g := m.GetGrant()
	if g == nil {
		if !h.failing {
			actor.Log(ctx).Warn("entity: the coordinator does not answer", "kind", h.k.cfg.Name, "error", m.GetError())
		}
		h.failing, h.renewAt = true, now.Add(askAgain)
		return
	}
	h.failing = false
	h.lease, h.shards = g.GetLease().AsDuration(), int(g.GetShards())
	h.k.askFor.Store(int64(h.lease / 5))
	h.renewAt = h.asked.Add(h.lease / 5)
	until := h.asked.Add(h.lease / 4 * 3)
	if !now.Before(until) {
		return // it lapsed on its way
	}
	if g.GetTerm() < h.term {
		h.renewAt = now.Add(askAgain)
		return // of a coordinator that does not know it was replaced
	}
	h.until, h.term = until, g.GetTerm()
	before := h.served
	h.served = make(map[uint32]uint64, len(g.GetHeld()))
	for i, s := range g.GetHeld() {
		h.served[s] = g.GetEpochs()[i]
	}
	h.stopStrangers(ReasonMoved, now)
	for s := range before {
		if _, ok := h.served[s]; !ok && h.alive[s] == 0 {
			h.again = true // it is free
		}
	}
}

// stopStrangers tells the entities to end that this node no longer hosts,
// or hosts under another epoch.
func (h *entityHost[M]) stopStrangers(reason string, now time.Time) {
	for _, e := range h.entities {
		if h.served[e.shard] != e.epoch {
			h.stop(e, reason, now)
		}
	}
}

func (h *entityHost[M]) stop(e *running, reason string, now time.Time) {
	if e.stopped.IsZero() {
		e.stopped = now
		_ = h.self.Exit(e.pid, reason) // to a process of this node: it cannot fail
	}
}

// leaveBehind gives up on entities that were to end a lease ago, so that
// one that never does keeps no other node from its shard. Entity.Fence is
// what tells the two apart from then on.
func (h *entityHost[M]) leaveBehind(ctx context.Context, now time.Time) {
	for key, e := range h.entities {
		if _, ok := h.served[e.shard]; ok || e.stopped.IsZero() || now.Sub(e.stopped) < h.lease {
			continue
		}
		actor.Log(ctx).Error("entity: an entity did not end within a lease, and is left behind", "kind", h.k.cfg.Name, "key", key, "pid", e.pid)
		h.forget(key)
	}
}

// sweep ends the entities that have been idle for long enough.
func (h *entityHost[M]) sweep(now time.Time) {
	idle := h.k.idle
	if idle <= 0 {
		h.sweepAt = now.Add(time.Hour)
		return
	}
	h.sweepAt = now.Add(idle / 4)
	for _, e := range h.entities {
		i, ok := h.self.Node().Process(e.pid)
		if !ok {
			continue // its Down is on its way
		}
		if i.Received != e.received || i.Mailbox.Depth > 0 || i.BusyFor > 0 || i.CallsInFlight > 0 || i.Unanswered > 0 {
			e.received, e.active = i.Received, now
		}
		if now.Sub(e.active) >= idle {
			h.stop(e, ReasonIdle, now)
		}
	}
}

// Terminate ends the entities, and then tells the coordinator that their
// shards are free, so that others need not wait for the lease to end. If
// one has not ended by the time the lease lapses, nobody is told.
func (h *entityHost[M]) Terminate(ctx context.Context, _ error) {
	h.timer.Stop()
	n := h.self.Node()
	_ = n.Exit(ctx, h.renewer, proc.ReasonShutdown)
	if h.number == 0 {
		return // the coordinator never heard of it
	}
	for _, e := range h.entities {
		_ = n.Exit(ctx, e.pid, proc.ReasonShutdown)
	}
	ending, cancel := context.WithDeadline(ctx, h.until)
	defer cancel()
	for _, e := range h.entities {
		if _, err := n.Wait(ending, e.pid); err != nil && !errors.Is(err, proc.ErrNoProc) {
			return
		}
	}
	leaving, cancel := context.WithTimeout(ctx, lastWord)
	defer cancel()
	_, _ = n.Wait(leaving, h.renewer) // so that this is the last renewal
	_, err := h.k.cfg.Cluster.Call[*entityv1.Grant](leaving, n, coordinatorName(h.k.cfg.Cluster), &entityv1.Renew{
		Kind: h.k.cfg.Name, Host: h.self.PID().Proto(), Number: h.number + 1, Leaving: true,
	})
	if err != nil {
		actor.Log(ctx).Warn("entity: the coordinator was not told that this node leaves; its entities wait for the lease to end", "kind", h.k.cfg.Name, "error", err)
	}
}

// inspect is what a console shows of the host.
func (h *entityHost[M]) inspect() map[string]string {
	return map[string]string{
		"kind":     h.k.cfg.Name,
		"entities": strconv.Itoa(len(h.entities)),
		"shards":   fmt.Sprintf("%d of %d", len(h.served), h.shards),
		"lease":    time.Until(h.until).Round(time.Millisecond).String(),
	}
}

// renew is the process that asks the coordinator for its host, one renewal
// at a time, so that they arrive in order while the host goes on.
func (k *Kind[M]) renew(p *proc.Process[*entityv1.Renew]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(p.Context(), time.Duration(k.askFor.Load()))
		done := &entityv1.Renewed{Number: m.Body.GetNumber()}
		done.Grant, err = k.cfg.Cluster.Call[*entityv1.Grant](ctx, p, coordinatorName(k.cfg.Cluster), m.Body)
		cancel()
		if err != nil {
			done.Grant, done.Error = nil, err.Error()
		}
		if err := p.SendTo(p.Parent(), done); err != nil {
			return err
		}
	}
}
