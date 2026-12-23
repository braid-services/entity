package entity_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/actor"
	"braid.services/entity"
	"braid.services/leader"
	"braid.services/proc"
)

// room counts who came in. One that must outlive its process loads the
// count in Init, and saves it before it answers.
type room struct {
	actor.CallsOnly[*wrapperspb.StringValue]
	entity.Entity
	came int
}

func (r *room) HandleCall(_ context.Context, who *wrapperspb.StringValue) (proto.Message, error) {
	r.came++
	return wrapperspb.String(fmt.Sprintf("%s is number %d in the %s", who.GetValue(), r.came, r.Key)), nil
}

// One node runs the coordinator, hosts the rooms and calls them. In a
// cluster the voters run a Coordinator with a leader.File each, and every
// node that hosts or calls rooms runs Start.
func Example() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	node, err := proc.NewNode(proc.Config{Name: "a"})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := node.Stop(context.Background()); err != nil {
			log.Print(err)
		}
	}()

	cluster := leader.Cluster{Name: "rooms", Voters: []string{"a"}}
	if _, err := leader.Start(node, entity.Coordinator(cluster, leader.Memory())); err != nil {
		log.Fatal(err)
	}
	rooms, err := entity.Start(node, entity.Config[*wrapperspb.StringValue]{
		Name:    "room",
		Cluster: cluster,
		New: func(e entity.Entity) func(*proc.Process[*wrapperspb.StringValue]) error {
			return actor.Run(&room{Entity: e})
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() { // before the node stops, so that its rooms move at once
		if err := rooms.Stop(context.Background()); err != nil {
			log.Print(err)
		}
	}()

	for _, in := range [][2]string{{"kitchen", "ann"}, {"hall", "bob"}, {"kitchen", "cy"}} {
		said, err := rooms.Call[*wrapperspb.StringValue](ctx, node, in[0], wrapperspb.String(in[1]))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(said.GetValue())
	}
	// Output:
	// ann is number 1 in the kitchen
	// bob is number 1 in the hall
	// cy is number 2 in the kitchen
}
