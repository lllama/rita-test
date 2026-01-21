package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/synadia-labs/rita"
	"github.com/synadia-labs/rita/types"
)

// TestShipAfterCancelRace tests the opposite scenario:
// Cancel order, then Ship tries to happen during the cancel delay
func TestShipAfterCancelRace(t *testing.T) {
	// Start embedded NATS server
	opts := server.Options{
		Port:      -1,
		JetStream: true,
	}
	srv, err := server.NewServer(&opts)
	if err != nil {
		log.Fatalf("Failed to create NATS server: %v", err)
	}

	go srv.Start()
	defer srv.Shutdown()

	if !srv.ReadyForConnections(10 * time.Second) {
		log.Fatal("NATS server failed to start")
	}

	// Connect to NATS
	nc, err := nats.Connect(srv.ClientURL())
	if err != nil {
		log.Fatalf("Failed to connect to NATS: %v", err)
	}
	defer nc.Close()

	// Create type registry
	registryMap := map[string]*types.Type{
		"place-order": {
			Init: func() any { return &PlaceOrderCmd{} },
		},
		"order-placed": {
			Init: func() any { return &OrderPlacedEvent{} },
		},
		"ship-order": {
			Init: func() any { return &ShipOrderCmd{} },
		},
		"order-shipped": {
			Init: func() any { return &OrderShippedEvent{} },
		},
		"cancel-order": {
			Init: func() any { return &CancelOrderCmd{} },
		},
		"order-canceled": {
			Init: func() any { return &OrderCanceledEvent{} },
		},
	}
	registry, err := types.NewRegistry(registryMap)
	if err != nil {
		log.Fatalf("Failed to create registry: %v", err)
	}

	// Create Rita manager
	mgr, err := rita.New(nc, rita.WithRegistry(registry))
	if err != nil {
		log.Fatalf("Failed to create manager: %v", err)
	}

	ctx := context.Background()

	// Create event store
	es, err := mgr.CreateEventStore(ctx, rita.EventStoreConfig{
		Name: "orders-test-ship-after-cancel",
	})
	if err != nil {
		log.Fatalf("Failed to create event store: %v", err)
	}
	defer mgr.DeleteEventStore(ctx, "orders-test-ship-after-cancel")

	fmt.Println()
	fmt.Println("=== Test: Ship After Cancel (Race Condition) ===")
	fmt.Println()

	// Create a model for watching state
	orderState := &OrderAggregate{}
	model := rita.NewModel(orderState)

	// Start watching for events
	watcher, err := es.Watch(ctx, model)
	if err != nil {
		log.Fatalf("Failed to create watcher: %v", err)
	}
	defer watcher.Stop()

	// Place order
	fmt.Println("1. Placing Order...")
	_, _, err = es.DecideAndEvolve(ctx, model, &rita.Command{
		Data: &PlaceOrderCmd{
			OrderID: "ORD-002",
			Item:    "Gadget",
			Qty:     3,
			Price:   49.99,
		},
	})
	if err != nil {
		log.Printf("Error placing order: %v\n", err)
	}

	err = model.View(func(state *OrderAggregate) error {
		fmt.Printf("   Order Status: %s\n\n", state.Status)
		return nil
	})

	fmt.Println("2. Testing Ship vs Cancel Race (opposite direction)...")
	fmt.Println("   Starting CancelOrder (validates, then 3-second delay, then persists)...")
	fmt.Println("   Starting ShipOrder (will try after 1 second, during cancel delay)...")
	fmt.Println()

	var wg sync.WaitGroup
	var cancelErr, shipErr error

	// Goroutine 1: Cancel the order (slow operation)
	wg.Add(1)
	go func() {
		defer wg.Done()
		cmd := &CancelOrderCmd{OrderID: "ORD-002"}

		// Load current state for validation
		ordState := &OrderAggregate{}
		lastSeq, err := es.Evolve(ctx, ordState, rita.WithFilters("order.ORD-002"))
		if err != nil {
			cancelErr = fmt.Errorf("failed to load order state: %w", err)
			return
		}

		// Decide on events
		events, err := ordState.Decide(&rita.Command{Data: cmd})
		if err != nil {
			cancelErr = fmt.Errorf("validation failed: %w", err)
			return
		}

		// Set optimistic locking
		for _, e := range events {
			e.Expect = rita.ExpectSequence(lastSeq)
		}

		fmt.Println("   [CancelOrder] Validation passed, entering 3-second delay...")

		// Simulate long-running operation
		time.Sleep(3 * time.Second)

		fmt.Println("   [CancelOrder] Delay complete, appending event with optimistic lock...")

		// Append with optimistic locking
		_, err = es.Append(ctx, events)
		if err != nil {
			cancelErr = fmt.Errorf("failed to append event: %w", err)
			fmt.Printf("   [CancelOrder] Expected - another command modified the order during delay\n")
			return
		}

		fmt.Println("   [CancelOrder] Event appended successfully")
	}()

	// Goroutine 2: Try to ship (starts after 1 second)
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(1 * time.Second)

		fmt.Println("   [ShipOrder] Attempting to ship (during cancel delay)...")

		cmd := &ShipOrderCmd{OrderID: "ORD-002"}

		// Load current state for validation
		ordState := &OrderAggregate{}
		_, err := es.Evolve(ctx, ordState, rita.WithFilters("order.ORD-002"))
		if err != nil {
			shipErr = fmt.Errorf("failed to load order state: %w", err)
			return
		}

		// Try to decide - should succeed since OrderCanceled isn't persisted yet
		events, err := ordState.Decide(&rita.Command{Data: cmd})
		if err != nil {
			shipErr = fmt.Errorf("validation failed: %w", err)
			fmt.Printf("   [ShipOrder] Error during validation: %v\n", err)
			return
		}

		// Try to append (without optimistic locking for this scenario)
		_, err = es.Append(ctx, events)
		if err != nil {
			shipErr = fmt.Errorf("failed to append event: %w", err)
			fmt.Printf("   [ShipOrder] Error appending: %v\n", err)
			return
		}

		fmt.Println("   [ShipOrder] Ship event appended successfully")
	}()

	wg.Wait()

	// Wait for watcher
	time.Sleep(100 * time.Millisecond)

	// Display final state
	fmt.Println("\n3. Final Order State:")
	err = model.View(func(state *OrderAggregate) error {
		fmt.Printf("   OrderID: %s\n", state.OrderID)
		fmt.Printf("   Status: %s\n", state.Status)
		if !state.ShippedAt.IsZero() {
			fmt.Printf("   Shipped At: %s\n", state.ShippedAt.Format(time.RFC3339))
		}
		if !state.CanceledAt.IsZero() {
			fmt.Printf("   Canceled At: %s\n", state.CanceledAt.Format(time.RFC3339))
		}
		return nil
	})

	// Print results
	fmt.Println("\n4. Test Results:")
	fmt.Println("   CancelOrder Timeline:")
	if cancelErr != nil {
		fmt.Printf("     - CONFLICT DETECTED: %v\n", cancelErr)
	} else {
		fmt.Println("     - SUCCESS: Event appended")
	}

	fmt.Println("   ShipOrder Timeline:")
	if shipErr != nil {
		fmt.Printf("     - ERROR: %v\n", shipErr)
	} else {
		fmt.Println("     - SUCCESS: Event appended")
	}

	fmt.Println("\n=== Test Complete ===")
	fmt.Println("In this test:")
	fmt.Println("- Cancel starts first with a 3-second delay")
	fmt.Println("- Ship attempts after 1 second (during cancel delay)")
	fmt.Println("- Both validations pass (based on current state)")
	fmt.Println("- Both events get appended to the stream")
	fmt.Println("- Final state shows both canceled and shipped (order of events matters)")
}

// TestValidationFailureOnCancellation tests direct validation failure
func TestValidationFailureOnCancellation(t *testing.T) {
	// Start embedded NATS server
	opts := server.Options{
		Port:      -1,
		JetStream: true,
	}
	srv, err := server.NewServer(&opts)
	if err != nil {
		log.Fatalf("Failed to create NATS server: %v", err)
	}

	go srv.Start()
	defer srv.Shutdown()

	if !srv.ReadyForConnections(10 * time.Second) {
		log.Fatal("NATS server failed to start")
	}

	nc, err := nats.Connect(srv.ClientURL())
	if err != nil {
		log.Fatalf("Failed to connect to NATS: %v", err)
	}
	defer nc.Close()

	registryMap := map[string]*types.Type{
		"place-order": {
			Init: func() any { return &PlaceOrderCmd{} },
		},
		"order-placed": {
			Init: func() any { return &OrderPlacedEvent{} },
		},
		"ship-order": {
			Init: func() any { return &ShipOrderCmd{} },
		},
		"order-shipped": {
			Init: func() any { return &OrderShippedEvent{} },
		},
		"cancel-order": {
			Init: func() any { return &CancelOrderCmd{} },
		},
		"order-canceled": {
			Init: func() any { return &OrderCanceledEvent{} },
		},
	}
	registry, err := types.NewRegistry(registryMap)
	if err != nil {
		log.Fatalf("Failed to create registry: %v", err)
	}

	mgr, err := rita.New(nc, rita.WithRegistry(registry))
	if err != nil {
		log.Fatalf("Failed to create manager: %v", err)
	}

	ctx := context.Background()

	es, err := mgr.CreateEventStore(ctx, rita.EventStoreConfig{
		Name: "orders-test-validation",
	})
	if err != nil {
		log.Fatalf("Failed to create event store: %v", err)
	}
	defer mgr.DeleteEventStore(ctx, "orders-test-validation")

	fmt.Println()
	fmt.Println("=== Test: Validation Prevents Invalid State Transitions ===")
	fmt.Println()

	// Create model
	orderState := &OrderAggregate{}
	model := rita.NewModel(orderState)

	watcher, err := es.Watch(ctx, model)
	if err != nil {
		log.Fatalf("Failed to create watcher: %v", err)
	}
	defer watcher.Stop()

	// Place and ship an order
	fmt.Println("1. Placing and Shipping Order...")
	_, _, _ = es.DecideAndEvolve(ctx, model, &rita.Command{
		Data: &PlaceOrderCmd{
			OrderID: "ORD-003",
			Item:    "Doohickey",
			Qty:     1,
			Price:   29.99,
		},
	})

	_, _, _ = es.DecideAndEvolve(ctx, model, &rita.Command{
		Data: &ShipOrderCmd{
			OrderID: "ORD-003",
		},
	})

	time.Sleep(100 * time.Millisecond)

	err = model.View(func(state *OrderAggregate) error {
		fmt.Printf("   Order Status: %s\n\n", state.Status)
		return nil
	})

	// Try to cancel shipped order
	fmt.Println("2. Attempting to Cancel Shipped Order...")
	_, _, err = es.DecideAndEvolve(ctx, model, &rita.Command{
		Data: &CancelOrderCmd{
			OrderID: "ORD-003",
		},
	})

	if err != nil {
		fmt.Printf("   Result: VALIDATION REJECTED ✓\n")
		fmt.Printf("   Error: %v\n\n", err)
	} else {
		fmt.Printf("   Result: UNEXPECTED SUCCESS ✗\n\n")
	}

	// Final state should still show shipped
	err = model.View(func(state *OrderAggregate) error {
		fmt.Printf("3. Final State:\n")
		fmt.Printf("   Status: %s (remains shipped)\n\n", state.Status)
		return nil
	})

	fmt.Println("=== Test Complete ===")
	fmt.Println("Validation logic in the Decide() method ensures that:")
	fmt.Println("- Orders cannot be canceled after being shipped")
	fmt.Println("- This prevents invalid state transitions")
}
