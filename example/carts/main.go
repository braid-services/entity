// Command carts runs shopping carts as entities on three nodes, each a
// process of its own, and then kills one, brings it back and stops another,
// to show where the carts go:
//
//	go run ./example/carts
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"braid.services/actor"
	"braid.services/entity"
	"braid.services/leader"
	"braid.services/proc"
	"braid.services/proc/procserver"

	cartsv1 "braid.services/entity/example/carts/proto/carts/v1"
)

const lease = 4 * time.Second

func main() {
	log.SetFlags(0)
	name := flag.String("node", "", "run only this node: a, b or c")
	peers := flag.String("peers", "", "where each node is: a=host:port,...")
	dir := flag.String("dir", "", "where the node keeps its vote")
	flag.Parse()
	var err error
	if *name != "" {
		err = runNode(*name, parse(*peers), *dir)
	} else {
		err = show()
	}
	if err != nil {
		log.Fatal(err)
	}
}

// start runs a proc node among peers.
func start(name string, peers proc.StaticResolver) (*proc.Node, func(context.Context) error, error) {
	lis, err := net.Listen("tcp", peers[name])
	if err != nil {
		return nil, nil, err
	}
	return procserver.Start(context.Background(), proc.Config{
		Name:        name,
		Resolver:    peers,
		Admit:       proc.AdmitAll, // all of this runs on one machine
		DialOptions: procserver.Plaintext,
		DialBackoff: 100 * time.Millisecond,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, lis)
}

// runNode is one of the three: it votes for the coordinator and hosts
// carts, until it is told to stop.
func runNode(name string, peers proc.StaticResolver, dir string) error {
	n, stop, err := start(name, peers)
	if err != nil {
		return err
	}
	store := leader.File(filepath.Join(dir, name+".state"))
	if _, err := leader.Start(n, entity.Coordinator(cluster, store, entity.WithLease(lease))); err != nil {
		return err
	}
	k, err := carts(n, true)
	if err != nil {
		return err
	}
	told := make(chan os.Signal, 1)
	signal.Notify(told, syscall.SIGTERM)
	<-told
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = k.Stop(ctx) // the carts first, while the coordinator is there to hear of it
	if resigned := cluster.Resign(ctx, n); !errors.Is(resigned, leader.ErrNotLeader) {
		err = errors.Join(err, resigned)
	}
	return errors.Join(err, stop(ctx))
}

// shop is the node that calls the carts, and starts and stops the others.
type shop struct {
	node  *proc.Node
	carts *entity.Kind[*cartsv1.Add]
	peers proc.StaticResolver
	dir   string
	nodes map[string]*exec.Cmd
}

func show() error {
	dir, err := os.MkdirTemp("", "carts")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	s := &shop{peers: proc.StaticResolver{}, dir: dir, nodes: map[string]*exec.Cmd{}}
	for _, name := range append([]string{"shop"}, cluster.Voters...) {
		if s.peers[name], err = freeAddr(); err != nil {
			return err
		}
	}
	n, stop, err := start("shop", s.peers)
	if err != nil {
		return err
	}
	defer func() { _ = stop(context.Background()) }()
	s.node = n
	if _, err := n.Spawn(actor.Run(newStore()), proc.WithName("database")); err != nil {
		return err
	}
	if s.carts, err = carts(n, false); err != nil {
		return err
	}
	defer func() {
		for _, cmd := range s.nodes {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	for _, name := range cluster.Voters {
		if err := s.run(name); err != nil {
			return err
		}
	}
	return s.tour()
}

func (s *shop) tour() error {
	const first = "cart-1"
	if _, err := s.add(first, ""); err != nil {
		return err
	}
	time.Sleep(2 * time.Second) // for all three to join
	if err := s.spread("apple"); err != nil {
		return err
	}
	c, err := s.add(first, "pear")
	if err != nil {
		return err
	}
	lost := c.GetNode()
	fmt.Printf("\n%s is on %s: %v\n", first, lost, c.GetItems())

	fmt.Printf("\nkill -9 %s\n", lost)
	cmd := s.nodes[lost]
	if err := errors.Join(cmd.Process.Kill(), ignore(cmd.Wait())); err != nil {
		return err
	}
	began := time.Now()
	if c, err = s.add(first, "plum"); err != nil {
		return err
	}
	fmt.Printf("%s is on %s after %v, once the lease of %v ended: %v\n", first, c.GetNode(), time.Since(began).Round(100*time.Millisecond), lease, c.GetItems())
	if err := s.spread(""); err != nil {
		return err
	}

	fmt.Printf("\n%s starts again\n", lost)
	if err := s.run(lost); err != nil {
		return err
	}
	time.Sleep(2 * time.Second)
	if err := s.spread(""); err != nil {
		return err
	}

	if c, err = s.add(first, ""); err != nil {
		return err
	}
	leaves := c.GetNode()
	fmt.Printf("\n%s is on %s, which is told to stop\n", first, leaves)
	cmd = s.nodes[leaves]
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}
	began = time.Now()
	if err := cmd.Wait(); err != nil {
		return fmt.Errorf("%s: %w", leaves, err)
	}
	stopped := time.Since(began)
	if c, err = s.add(first, "fig"); err != nil {
		return err
	}
	fmt.Printf("%s stopped in %v, and %s was on %s %v later: %v\n", leaves, stopped.Round(time.Millisecond), first, c.GetNode(), (time.Since(began) - stopped).Round(time.Millisecond), c.GetItems())
	delete(s.nodes, leaves)
	return s.spread("")
}

// add puts item in a cart, asking again while the cart is on the move.
func (s *shop) add(cart, item string) (*cartsv1.Cart, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for {
		c, err := s.carts.Call[*cartsv1.Cart](ctx, s.node, cart, &cartsv1.Add{Item: item})
		if !errors.Is(err, proc.ErrNoProc) && !errors.Is(err, proc.ErrNoConnection) || ctx.Err() != nil {
			return c, err
		}
		time.Sleep(50 * time.Millisecond) // a real shop would give each item an ID, to add it once
	}
}

// spread puts item in each of 30 carts, and prints where they are.
func (s *shop) spread(item string) error {
	const n = 30
	on := map[string]int{}
	var mu sync.Mutex
	var errs []error
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			c, err := s.add(fmt.Sprintf("cart-%d", i+1), item)
			mu.Lock()
			defer mu.Unlock()
			on[c.GetNode()]++
			errs = append(errs, err)
		})
	}
	wg.Wait()
	fmt.Printf("%d carts:", n)
	for _, name := range cluster.Voters {
		fmt.Printf("  %s %2d %s", name, on[name], strings.Repeat("#", on[name]))
	}
	fmt.Println()
	return errors.Join(errs...)
}

// run starts one of the three as a process.
func (s *shop) run(name string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	var peers []string
	for p, addr := range s.peers {
		peers = append(peers, p+"="+addr)
	}
	cmd := exec.Command(self, "-node", name, "-peers", strings.Join(peers, ","), "-dir", s.dir)
	cmd.Stderr = os.Stderr
	s.nodes[name] = cmd
	return cmd.Start()
}

func parse(peers string) proc.StaticResolver {
	r := proc.StaticResolver{}
	for p := range strings.SplitSeq(peers, ",") {
		name, addr, _ := strings.Cut(p, "=")
		r[name] = addr
	}
	return r
}

func freeAddr() (string, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer func() { _ = lis.Close() }()
	return lis.Addr().String(), nil
}

// ignore is nil for the error of a process that was killed.
func ignore(err error) error {
	if _, ok := errors.AsType[*exec.ExitError](err); ok {
		return nil
	}
	return err
}
