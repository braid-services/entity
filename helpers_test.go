package entity_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/actor"
	"braid.services/entity"
	"braid.services/leader"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

type number = *wrapperspb.Int64Value

const (
	fail  = -1 // a counter called with it fails
	stuck = -2 // a counter sent it does not end until the world lets it
)

var errFailed = errors.New("counter: failed")

// world is a cluster of three voters, v1 to v3, and nodes that host
// counters, which keep their totals in one database. It watches that no key
// has two counters at once.
type world struct {
	*proctest.Cluster
	t       *testing.T
	cluster leader.Cluster
	stores  map[string]leader.Store
	opts    []entity.Option
	idle    time.Duration
	ending  time.Duration // how long a counter takes to end
	overlap bool          // two counters of a key are no error
	release chan struct{}
	silent  sync.Map // the nodes that are

	mu      sync.Mutex
	totals  map[string]int64
	fences  map[string]uint64 // the highest seen for each key
	runs    map[string]string // key to the node it runs on
	starts  map[string]int
	ends    map[string]string // why each last ended
	refused int
}

func newWorld(t *testing.T, nodes ...string) *world {
	voters := []string{"v1", "v2", "v3"}
	w := &world{
		t:       t,
		cluster: leader.Cluster{Name: "test", Voters: voters},
		stores:  map[string]leader.Store{},
		release: make(chan struct{}),
		totals:  map[string]int64{},
		fences:  map[string]uint64{},
		runs:    map[string]string{},
		starts:  map[string]int{},
		ends:    map[string]string{},
	}
	for _, v := range voters {
		w.stores[v] = leader.Memory()
	}
	w.Cluster = proctest.NewWith(t, []proctest.Option{proctest.WithConfig(w.muffle)}, append(voters, nodes...)...)
	return w
}

// silence has nothing that node sends or is sent arrive any more, and no
// link of it break, as when its machine loses power.
func (w *world) silence(node string) { w.silent.Store(node, true) }

// muffle puts silence on the links that the node called name dials.
func (w *world) muffle(name string, cfg *proc.Config) {
	dial := cfg.DialOptions
	cfg.DialOptions = func(peer string) []grpc.DialOption {
		quiet := func() bool {
			_, a := w.silent.Load(name)
			_, b := w.silent.Load(peer)
			return a || b
		}
		return append(dial(peer), grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, open grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			if quiet() {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			s, err := open(ctx, desc, cc, method, opts...)
			return &muffled{ClientStream: s, quiet: quiet}, err
		}))
	}
}

// muffled is a link whose frames are lost while quiet says so.
type muffled struct {
	grpc.ClientStream
	quiet func() bool
}

func (m *muffled) SendMsg(f any) error {
	if m.quiet() {
		return nil
	}
	return m.ClientStream.SendMsg(f)
}

// voting is w with its voters started.
func (w *world) voting() *world {
	for _, v := range w.cluster.Voters {
		w.vote(v)
	}
	return w
}

func (w *world) vote(node string) {
	w.t.Helper()
	if _, err := leader.Start(w.Node(node), entity.Coordinator(w.cluster, w.stores[node], w.opts...)); err != nil {
		w.t.Fatal(err)
	}
}

// leads is the voter that leads, as the others say.
func (w *world) leads() string {
	w.t.Helper()
	for range 200 {
		for _, v := range w.cluster.Voters {
			if i, err := w.cluster.Status(w.t.Context(), w.Node(v), v); err == nil && i.Role == leader.Leader && !i.Singleton.IsZero() {
				return v
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	w.t.Fatal("no voter leads")
	return ""
}

func (w *world) config() entity.Config[number] {
	return entity.Config[number]{Name: "counter", Cluster: w.cluster, Idle: w.idle}
}

// host has node host counters.
func (w *world) host(node string) *entity.Kind[number] {
	w.t.Helper()
	cfg := w.config()
	cfg.New = func(e entity.Entity) func(*proc.Process[number]) error {
		return actor.Run(&counter{w: w, node: node, e: e})
	}
	return w.start(node, cfg)
}

// caller has node call counters and host none.
func (w *world) caller(node string) *entity.Kind[number] {
	w.t.Helper()
	return w.start(node, w.config())
}

func (w *world) start(node string, cfg entity.Config[number]) *entity.Kind[number] {
	w.t.Helper()
	k, err := entity.Start(w.Node(node), cfg)
	if err != nil {
		w.t.Fatal(err)
	}
	return k
}

// add calls key's counter from node, for as long as within.
func (w *world) add(k *entity.Kind[number], node, key string, n int64, within time.Duration) (int64, error) {
	ctx, cancel := context.WithTimeout(w.t.Context(), within)
	defer cancel()
	total, err := k.Call[number](ctx, w.Node(node), key, wrapperspb.Int64(n))
	return total.GetValue(), err
}

func (w *world) mustAdd(k *entity.Kind[number], node, key string, n, want int64) {
	w.t.Helper()
	if got, err := w.add(k, node, key, n, 30*time.Second); err != nil || got != want {
		w.t.Fatalf("%s from %s: %d, %v; want %d", key, node, got, err, want)
	}
}

// where is the node each running counter is on.
func (w *world) where(key string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.runs[key]
}

func (w *world) started(key string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.starts[key]
}

func (w *world) ended(key string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ends[key]
}

// spread is how many counters each node runs.
func (w *world) spread() map[string]int {
	w.mu.Lock()
	defer w.mu.Unlock()
	m := map[string]int{}
	for _, node := range w.runs {
		m[node]++
	}
	return m
}

// counter is an entity that adds up what it is called with, and saves the
// total before it answers.
type counter struct {
	w     *world
	node  string
	e     entity.Entity
	total int64
	stuck bool
}

func (c *counter) Init(context.Context) error {
	w := c.w
	w.mu.Lock()
	defer w.mu.Unlock()
	if on, ok := w.runs[c.e.Key]; ok && !w.overlap {
		w.t.Errorf("%s starts on %s while it runs on %s", c.e.Key, c.node, on)
	}
	if c.e.Fence < w.fences[c.e.Key] {
		w.t.Errorf("%s starts on %s with fence %d after %d", c.e.Key, c.node, c.e.Fence, w.fences[c.e.Key])
	}
	w.runs[c.e.Key], w.fences[c.e.Key] = c.node, c.e.Fence
	w.starts[c.e.Key]++
	c.total = w.totals[c.e.Key]
	return nil
}

func (c *counter) Terminate(_ context.Context, err error) {
	if c.stuck {
		<-c.w.release
	}
	time.Sleep(c.w.ending)
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	if c.w.runs[c.e.Key] == c.node {
		delete(c.w.runs, c.e.Key)
	}
	c.w.ends[c.e.Key] = fmt.Sprint(err)
	if ee, ok := errors.AsType[*proc.ExitError](err); ok {
		c.w.ends[c.e.Key] = ee.Reason
	}
}

func (c *counter) HandleMessage(_ context.Context, n number) error {
	switch n.GetValue() {
	case fail:
		return errFailed
	case stuck:
		c.stuck = true
		return nil
	}
	c.save(n.GetValue())
	return nil
}

func (c *counter) HandleCall(_ context.Context, n number) (proto.Message, error) {
	if !c.save(n.GetValue()) {
		return nil, errors.New("counter: fenced off")
	}
	return wrapperspb.Int64(c.total), nil
}

// save has the database take the new total, unless a counter with a later
// fence wrote there.
func (c *counter) save(n int64) bool {
	w := c.w
	w.mu.Lock()
	defer w.mu.Unlock()
	if c.e.Fence < w.fences[c.e.Key] {
		w.refused++
		return false
	}
	c.total += n
	w.totals[c.e.Key] = c.total
	return true
}
