package entity

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/actor"
	"braid.services/leader"
	"braid.services/proc"

	entityv1 "braid.services/entity/proto/braid/entity/v1"
)

const (
	defaultLease  = 10 * time.Second
	minLease      = 2 * time.Second
	defaultShards = 256
	maxShards     = 4096
)

// Option configures a Coordinator.
type Option func(*options)

type options struct {
	lease  time.Duration
	shards int
}

// WithLease sets how long a node keeps its entities without the
// coordinator hearing from it: 10s by default, and 2s at least. It is about
// how long the entities of a node that crashed are out of reach. Voters may
// be restarted with another lease one at a time.
//
// It is to be more than eight times the ElectionTimeout of the Spec, 150ms
// unless changed. It panics if d is under 2s.
func WithLease(d time.Duration) Option {
	if d < minLease {
		panic(fmt.Sprintf("entity: WithLease: %v is under %v", d, minLease))
	}
	return func(o *options) { o.lease = d }
}

// WithShards sets how many shards a kind is divided in: 256 by default, and
// 4096 at most. A node hosts whole shards, so ten times as many as there
// will ever be nodes spreads entities evenly. A kind keeps the number it
// first had. It panics if n is out of range.
func WithShards(n int) Option {
	if n < 1 || n > maxShards {
		panic(fmt.Sprintf("entity: WithShards: %d is not in 1 to %d", n, maxShards))
	}
	return func(o *options) { o.shards = n }
}

// Coordinator is the one process of a cluster that says which node hosts
// which entities, for leader.Start or leader.Child to run on the leader of
// cluster:
//
//	_, err := leader.Start(node, entity.Coordinator(cluster, leader.File("entity.state")))
//
// Each voter runs it, with a Store of its own and the same options. It
// serves every kind, and the voters need not host any.
//
// The Spec returned has leader's default timeouts, which may be changed
// (see WithLease).
func Coordinator(cluster leader.Cluster, store leader.Store, opts ...Option) leader.Spec[*entityv1.State] {
	o := options{lease: defaultLease, shards: defaultShards}
	for _, opt := range opts {
		opt(&o)
	}
	return leader.Spec[*entityv1.State]{
		Cluster:        cluster,
		Store:          store,
		MaxMessageSize: 1 << 20, // for a state of half of it
		Singleton: func(l *leader.Lease[*entityv1.State], kept *entityv1.State) (actor.ChildSpec, error) {
			c := &coordinator{options: o, lead: l, kept: kept}
			return actor.Child(coordinatorName(cluster), func() *coordinator { return c },
				proc.WithLabel("entity.coordinator"), proc.WithInspect(c.inspect)), nil
		},
	}
}

func coordinatorName(cluster leader.Cluster) string { return "entity.coordinator/" + cluster.Name }

// coordinator carries out what its table decides. leader runs one for each
// term, and never restarts it.
type coordinator struct {
	options
	lead  *leader.Lease[*entityv1.State]
	kept  *entityv1.State
	table *table
	timer *time.Timer
}

func (c *coordinator) Init(ctx context.Context) error {
	c.table = newTable(c.kept, c.lead.Term(), c.lease, c.shards, time.Now())
	c.kept = nil
	if err := c.keep(ctx); err != nil {
		return err
	}
	c.timer = tick(proc.Self(ctx), c.period())
	return nil
}

func (c *coordinator) Terminate(context.Context, error) { c.timer.Stop() }

func (c *coordinator) period() time.Duration { return c.lease / 10 }

// tick sends p a Tick after d.
func tick(p *proc.Process[proto.Message], d time.Duration) *time.Timer {
	n, self := p.Node(), p.Addr()
	return time.AfterFunc(d, func() { _ = self.Send(context.Background(), n, &entityv1.Tick{}) })
}

// keep has a majority of the voters hold what changed, for as long as this
// node leads, and then tells the hosts whose shards changed to renew. After
// an error the table is ahead of what is kept, and the coordinator must end.
func (c *coordinator) keep(ctx context.Context) error {
	self := proc.Self(ctx)
	if c.table.changed {
		if err := c.lead.Checkpoint(self.Context(), c.table.state()); err != nil {
			return fmt.Errorf("entity: this node leads no more: %w", err)
		}
		c.table.changed = false
	}
	for pid := range c.table.hurry {
		go func() { // a peer out of reach holds up no one
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = proc.AddrOf[*entityv1.Hurry](pid).Send(ctx, self.Node(), &entityv1.Hurry{})
		}()
	}
	clear(c.table.hurry)
	return nil
}

func (c *coordinator) HandleCall(ctx context.Context, req proto.Message) (proto.Message, error) {
	switch r := req.(type) {
	case *entityv1.Look:
		return c.table.look(r.GetKind()), nil
	case *entityv1.Renew:
		if err := c.table.renew(r, time.Now()); err != nil {
			return nil, err
		}
		if err := c.keep(ctx); err != nil {
			_ = actor.Later(ctx).Reply(nil, err) // ErrStop alone answers with no error
			return nil, actor.ErrStop
		}
		if r.GetLeaving() {
			return &entityv1.Grant{}, nil
		}
		return c.table.grant(r.GetKind(), proc.PIDFromProto(r.GetHost())), nil
	}
	return nil, fmt.Errorf("entity: the coordinator takes no %s", proto.MessageName(req))
}

func (c *coordinator) HandleMessage(ctx context.Context, msg proto.Message) error {
	if _, ok := msg.(*entityv1.Tick); !ok {
		actor.Log(ctx).Warn("entity: the coordinator dropped a message", "from", proc.Sender(ctx), "type", proto.MessageName(msg))
		return nil
	}
	c.table.tick(time.Now())
	if err := c.keep(ctx); err != nil {
		return err
	}
	c.timer.Reset(c.period())
	return nil
}

// inspect is what a console shows of the coordinator: how many shards of
// each kind each host has.
func (c *coordinator) inspect() map[string]string {
	m := map[string]string{}
	if c.table == nil {
		return m
	}
	for name, k := range c.table.kinds {
		free, moving := 0, 0
		has := map[proc.PID]int{}
		for pid := range k.hosts {
			has[pid] = 0
		}
		for _, s := range k.shards {
			switch {
			case s.owner.IsZero():
				free++
			case s.revoked:
				moving++
			default:
				has[s.owner]++
			}
		}
		m[name+": shards"] = fmt.Sprintf("%d, %d free, %d moving", len(k.shards), free, moving)
		for pid, n := range has {
			m[name+": "+pid.Node] = strconv.Itoa(n)
		}
	}
	return m
}
