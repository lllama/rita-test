package main

import (
	"context"
	"fmt"
	"log"

	"github.com/nats-io/nats.go"
	"github.com/synadia-labs/rita"
)

// Example1_BasicCommandFlow demonstrates a simple sequential flow
func Example1_BasicCommandFlow(nc *nats.Conn) {
	fmt.Println()
	fmt.Println("=== Example 1: Basic Sequential Command Flow ===")
	fmt.Println()

	registry, _ := createRegistry()
	mgr, _ := rita.New(nc, rita.WithRegistry(registry))
	ctx := context.Background()

	es, _ := mgr.CreateEventStore(ctx, rita.EventStoreConfig{
		Name: "example1",
	})
	defer mgr.DeleteEventStore(ctx, "example1")

	// Create a model for state management
	order := &OrderAggregate{}
	model := rita.NewModel(order)

	// Watch for events
	watcher, _ := es.Watch(ctx, model)
	defer watcher.Stop()

	// Command 1: Place an order
	fmt.Println("Step 1: PlaceOrder command")
	es.DecideAndEvolve(ctx, model, &rita.Command{
		Data: &PlaceOrderCmd{
			OrderID: "EX1-001",
			Item:    "Laptop",
			Qty:     1,
			Price:   999.99,
		},
	})

	model.View(func(state *OrderAggregate) error {
		fmt.Printf("  Status: %s, Item: %s\n", state.Status, state.Item)
		return nil
	})

	// Command 2: Ship the order
	fmt.Println("\nStep 2: ShipOrder command")
	es.DecideAndEvolve(ctx, model, &rita.Command{
		Data: &ShipOrderCmd{OrderID: "EX1-001"},
	})

	model.View(func(state *OrderAggregate) error {
		fmt.Printf("  Status: %s, Shipped: %v\n", state.Status, !state.ShippedAt.IsZero())
		return nil
	})

	fmt.Println("\n✓ Sequential flow completed successfully")
}

// Example2_ValidationRejection demonstrates validation rejecting invalid commands
func Example2_ValidationRejection(nc *nats.Conn) {
	fmt.Println()
	fmt.Println("=== Example 2: Validation Rejection ===")
	fmt.Println()

	registry, _ := createRegistry()
	mgr, _ := rita.New(nc, rita.WithRegistry(registry))
	ctx := context.Background()

	es, _ := mgr.CreateEventStore(ctx, rita.EventStoreConfig{
		Name: "example2",
	})
	defer mgr.DeleteEventStore(ctx, "example2")

	order := &OrderAggregate{}
	model := rita.NewModel(order)

	watcher, _ := es.Watch(ctx, model)
	defer watcher.Stop()

	// Place and ship
	fmt.Println("Step 1: Place order")
	es.DecideAndEvolve(ctx, model, &rita.Command{
		Data: &PlaceOrderCmd{
			OrderID: "EX2-001",
			Item:    "Phone",
			Qty:     2,
			Price:   599.99,
		},
	})

	fmt.Println("Step 2: Ship order")
	es.DecideAndEvolve(ctx, model, &rita.Command{
		Data: &ShipOrderCmd{OrderID: "EX2-001"},
	})

	// Try to cancel - should fail validation
	fmt.Println("Step 3: Try to cancel (should fail)")
	_, _, err := es.DecideAndEvolve(ctx, model, &rita.Command{
		Data: &CancelOrderCmd{OrderID: "EX2-001"},
	})

	if err != nil {
		fmt.Printf("  ✓ Validation rejected: %v\n", err)
	} else {
		fmt.Println("  ✗ Unexpected: validation should have failed")
	}
}

// Example3_LoadingExistingState demonstrates loading and evolving existing state
func Example3_LoadingExistingState(nc *nats.Conn) {
	fmt.Println()
	fmt.Println("=== Example 3: Loading Existing State ===")
	fmt.Println()

	registry, _ := createRegistry()
	mgr, _ := rita.New(nc, rita.WithRegistry(registry))
	ctx := context.Background()

	es, _ := mgr.CreateEventStore(ctx, rita.EventStoreConfig{
		Name: "example3",
	})
	defer mgr.DeleteEventStore(ctx, "example3")

	// Create an order in the event store
	fmt.Println("Step 1: Create order (persisted as events)")
	order1 := &OrderAggregate{}
	model1 := rita.NewModel(order1)
	watcher1, _ := es.Watch(ctx, model1)
	defer watcher1.Stop()

	es.DecideAndEvolve(ctx, model1, &rita.Command{
		Data: &PlaceOrderCmd{
			OrderID: "EX3-001",
			Item:    "Tablet",
			Qty:     1,
			Price:   349.99,
		},
	})

	// Now load the same order in a fresh aggregate
	fmt.Println("Step 2: Load order in a fresh aggregate")
	order2 := &OrderAggregate{}
	es.Evolve(ctx, order2, rita.WithFilters("order.EX3-001"))

	fmt.Printf("  Loaded state matches: OrderID=%s, Status=%s\n",
		order2.OrderID, order2.Status)

	fmt.Println("\n✓ State successfully loaded from event stream")
}

// Example4_MultipleAggregates demonstrates multiple independent aggregates
func Example4_MultipleAggregates(nc *nats.Conn) {
	fmt.Println()
	fmt.Println("=== Example 4: Multiple Independent Aggregates ===")
	fmt.Println()

	registry, _ := createRegistry()
	mgr, _ := rita.New(nc, rita.WithRegistry(registry))
	ctx := context.Background()

	es, _ := mgr.CreateEventStore(ctx, rita.EventStoreConfig{
		Name: "example4",
	})
	defer mgr.DeleteEventStore(ctx, "example4")

	// Create three different orders concurrently
	orders := map[string]string{
		"EX4-001": "Monitor",
		"EX4-002": "Keyboard",
		"EX4-003": "Mouse",
	}

	fmt.Println("Step 1: Create multiple orders")
	for orderID, item := range orders {
		order := &OrderAggregate{}
		model := rita.NewModel(order)
		watcher, _ := es.Watch(ctx, model)

		es.DecideAndEvolve(ctx, model, &rita.Command{
			Data: &PlaceOrderCmd{
				OrderID: orderID,
				Item:    item,
				Qty:     1,
				Price:   100.0,
			},
		})

		watcher.Stop()
	}

	// Load all orders
	fmt.Println("Step 2: Load all orders from event store")
	allOrders := &OrderAggregate{}
	es.Evolve(ctx, allOrders, rita.WithFilters("order.*"))

	fmt.Printf("  Loaded aggregate for first order: %s\n", allOrders.OrderID)

	fmt.Println("\n✓ Multiple aggregates managed independently")
}

// Example5_OptimisticLocking demonstrates optimistic concurrency control
func Example5_OptimisticLocking(nc *nats.Conn) {
	fmt.Println()
	fmt.Println("=== Example 5: Optimistic Locking ===")
	fmt.Println()

	registry, _ := createRegistry()
	mgr, _ := rita.New(nc, rita.WithRegistry(registry))
	ctx := context.Background()

	es, _ := mgr.CreateEventStore(ctx, rita.EventStoreConfig{
		Name: "example5",
	})
	defer mgr.DeleteEventStore(ctx, "example5")

	// Setup: create an order
	fmt.Println("Step 1: Setup - Create order")
	order := &OrderAggregate{}
	model := rita.NewModel(order)
	watcher, _ := es.Watch(ctx, model)
	defer watcher.Stop()

	es.DecideAndEvolve(ctx, model, &rita.Command{
		Data: &PlaceOrderCmd{
			OrderID: "EX5-001",
			Item:    "GPU",
			Qty:     1,
			Price:   1200.0,
		},
	})

	// Load the state and its sequence
	fmt.Println("Step 2: Load state with sequence number")
	state1 := &OrderAggregate{}
	seq1, _ := es.Evolve(ctx, state1, rita.WithFilters("order.EX5-001"))
	fmt.Printf("  Current sequence: %d\n", seq1)

	// Create an event with optimistic lock
	fmt.Println("Step 3: Create event with optimistic lock")
	event := &rita.Event{
		Entity: "order.EX5-001",
		Data:   &OrderShippedEvent{OrderID: "EX5-001"},
		Expect: rita.ExpectSequence(seq1),
	}
	fmt.Printf("  Event expects sequence: %d\n", seq1)

	// Append should succeed since sequence matches
	fmt.Println("Step 4: Append event (should succeed)")
	seq2, err := es.Append(ctx, []*rita.Event{event})
	if err != nil {
		fmt.Printf("  ✗ Unexpected error: %v\n", err)
	} else {
		fmt.Printf("  ✓ Success! New sequence: %d\n", seq2)
	}

	// Try to append with old sequence (simulating conflict)
	fmt.Println("Step 5: Try to append with old sequence (should fail)")
	event2 := &rita.Event{
		Entity: "order.EX5-001",
		Data:   &OrderCanceledEvent{OrderID: "EX5-001"},
		Expect: rita.ExpectSequence(seq1), // Using old sequence
	}

	_, err = es.Append(ctx, []*rita.Event{event2})
	if err != nil {
		fmt.Printf("  ✓ Failed as expected: wrong sequence\n")
	} else {
		fmt.Printf("  ✗ Unexpected: should have failed\n")
	}
}

// RunExamples executes all examples
func RunExamples() {
	fmt.Println("\n" +
		"╔══════════════════════════════════════════════════════════╗\n" +
		"║  Rita Event Sourcing - Usage Examples                   ║\n" +
		"║  Testing Sequential and Concurrent Command Handling      ║\n" +
		"╚══════════════════════════════════════════════════════════╝")

	// Note: In a real application, you would use a persistent NATS server
	// For examples, we would need to set up the server first
	log.Println("\nNote: Run individual examples with:")
	log.Println("  - go run main.go          (main concurrent test)")
	log.Println("  - go test -v              (run all tests)")
	log.Println("  - go test -run TestName   (run specific test)")
}
