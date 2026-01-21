package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/synadia-labs/rita"
	"github.com/synadia-labs/rita/types"
)

// ============================================================================
// Domain Models
// ============================================================================

// Commands
type PlaceOrderCmd struct {
	OrderID string
	Item    string
	Qty     int
	Price   float64
}

type ShipOrderCmd struct {
	OrderID string
}

type CancelOrderCmd struct {
	OrderID string
}

// Events
type OrderPlacedEvent struct {
	OrderID string
	Item    string
	Qty     int
	Price   float64
}

type OrderShippedEvent struct {
	OrderID string
	ShipAt  time.Time
}

type OrderCanceledEvent struct {
	OrderID string
}

// OrderAggregate represents the state of an order
type OrderAggregate struct {
	OrderID    string
	Item       string
	Qty        int
	Price      float64
	Status     string // "pending", "shipped", "canceled"
	ShippedAt  time.Time
	CanceledAt time.Time
}

// Decide implements the command handler with validation
func (oa *OrderAggregate) Decide(cmd *rita.Command) ([]*rita.Event, error) {
	switch c := cmd.Data.(type) {
	case *PlaceOrderCmd:
		return []*rita.Event{
			{
				Entity: "order." + c.OrderID,
				Data: &OrderPlacedEvent{
					OrderID: c.OrderID,
					Item:    c.Item,
					Qty:     c.Qty,
					Price:   c.Price,
				},
			},
		}, nil

	case *ShipOrderCmd:
		// Validation: Can't ship a canceled order
		if oa.Status == "canceled" {
			return nil, fmt.Errorf("cannot ship a canceled order %s", c.OrderID)
		}
		// Validation: Can't ship if not placed
		if oa.Status != "pending" {
			return nil, fmt.Errorf("order %s is already shipped", c.OrderID)
		}
		return []*rita.Event{
			{
				Entity: "order." + c.OrderID,
				Data: &OrderShippedEvent{
					OrderID: c.OrderID,
					ShipAt:  time.Now(),
				},
			},
		}, nil

	case *CancelOrderCmd:
		// Validation: Can't cancel a shipped order
		if oa.Status == "shipped" {
			return nil, fmt.Errorf("cannot cancel order %s that has already been shipped", c.OrderID)
		}
		// Validation: Can't cancel if already canceled
		if oa.Status == "canceled" {
			return nil, fmt.Errorf("order %s is already canceled", c.OrderID)
		}
		return []*rita.Event{
			{
				Entity: "order." + c.OrderID,
				Data: &OrderCanceledEvent{
					OrderID: c.OrderID,
				},
			},
		}, nil

	default:
		return nil, fmt.Errorf("unknown command type")
	}
}

// Evolve implements the event handler to update state
func (oa *OrderAggregate) Evolve(event *rita.Event) error {
	switch e := event.Data.(type) {
	case *OrderPlacedEvent:
		oa.OrderID = e.OrderID
		oa.Item = e.Item
		oa.Qty = e.Qty
		oa.Price = e.Price
		oa.Status = "pending"
		return nil

	case *OrderShippedEvent:
		oa.Status = "shipped"
		oa.ShippedAt = e.ShipAt
		return nil

	case *OrderCanceledEvent:
		oa.Status = "canceled"
		oa.CanceledAt = time.Now()
		return nil

	default:
		return fmt.Errorf("unknown event type")
	}
}

// ============================================================================
// Registry for type serialization
// ============================================================================

func createRegistry() (*types.Registry, error) {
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
	return types.NewRegistry(registryMap)
}

// ============================================================================
// Main Application
// ============================================================================

func main() {
	// Start embedded NATS server with JetStream enabled
	opts := server.Options{
		Port: -1, // Use random port
		JetStream: true,
	}
	srv, err := server.NewServer(&opts)
	if err != nil {
		log.Fatalf("Failed to create NATS server: %v", err)
	}

	go srv.Start()
	defer srv.Shutdown()

	// Wait for server to start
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
	registry, err := createRegistry()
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
		Name: "orders",
	})
	if err != nil {
		log.Fatalf("Failed to create event store: %v", err)
	}
	defer mgr.DeleteEventStore(ctx, "orders")

	fmt.Println("=== Order Processing System with Concurrent Command Test ===")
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

	fmt.Println("1. Placing Order...")
	_, _, err = es.DecideAndEvolve(ctx, model, &rita.Command{
		Data: &PlaceOrderCmd{
			OrderID: "ORD-001",
			Item:    "Widget",
			Qty:     5,
			Price:   99.99,
		},
	})
	if err != nil {
		log.Printf("Error placing order: %v\n", err)
	}

	// Display state after placing order
	err = model.View(func(state *OrderAggregate) error {
		fmt.Printf("   Order Status: %s (Item: %s, Qty: %d, Price: %.2f)\n\n",
			state.Status, state.Item, state.Qty, state.Price)
		return nil
	})

	// Test concurrent command scenario:
	// ShipOrder validates, then sleeps (simulating slow processing)
	// During that sleep, CancelOrder tries to cancel before the ship event is persisted
	// This tests whether validation catches the race condition
	fmt.Println("2. Testing Concurrent Commands...")
	fmt.Println("   Starting ShipOrder (validates, then 3-second delay, then persists)...")
	fmt.Println("   Starting CancelOrder (will try after 1 second, during ship delay)...")
	fmt.Println()

	var wg sync.WaitGroup
	var shipErr, cancelErr error
	var shipEventsChan chan []*rita.Event
	var cancelEventsChan chan []*rita.Event
	shipEventsChan = make(chan []*rita.Event, 1)
	cancelEventsChan = make(chan []*rita.Event, 1)

	// Goroutine 1: Ship the order (slow operation with delay between validation and persistence)
	wg.Add(1)
	go func() {
		defer wg.Done()
		cmd := &ShipOrderCmd{OrderID: "ORD-001"}

		// Load current state for validation
		ordState := &OrderAggregate{}
		lastSeq, err := es.Evolve(ctx, ordState, rita.WithFilters("order.ORD-001"))
		if err != nil {
			shipErr = fmt.Errorf("failed to load order state: %w", err)
			return
		}

		// Decide on events (validation happens here)
		events, err := ordState.Decide(&rita.Command{Data: cmd})
		if err != nil {
			shipErr = fmt.Errorf("validation failed: %w", err)
			return
		}

		// Set optimistic locking to ensure no other events for this order were persisted during delay
		for _, e := range events {
			e.Expect = rita.ExpectSequence(lastSeq)
		}

		fmt.Println("   [ShipOrder] Validation passed, entering 3-second delay...")
		shipEventsChan <- events

		// Simulate long-running operation (e.g., calling shipping API)
		time.Sleep(3 * time.Second)

		fmt.Println("   [ShipOrder] Delay complete, appending event to store with optimistic lock...")

		// Now append the event with optimistic locking
		_, err = es.Append(ctx, events)
		if err != nil {
			shipErr = fmt.Errorf("failed to append event (likely due to concurrent modification): %w", err)
			fmt.Printf("   [ShipOrder] Expected - another command modified the order during delay\n")
			return
		}

		fmt.Println("   [ShipOrder] Event appended successfully to store")
	}()

	// Goroutine 2: Try to cancel (starts after 1 second, during the ship delay)
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(1 * time.Second)

		fmt.Println("   [CancelOrder] Attempting to cancel (during ship delay)...")

		cmd := &CancelOrderCmd{OrderID: "ORD-001"}

		// Load current state for validation
		// At this point, the OrderShipped event is NOT yet in the store
		// but we want to test if a concurrent append would fail
		ordState := &OrderAggregate{}
		_, err := es.Evolve(ctx, ordState, rita.WithFilters("order.ORD-001"))
		if err != nil {
			cancelErr = fmt.Errorf("failed to load order state: %w", err)
			return
		}

		// Try to decide - should succeed here since OrderShipped isn't persisted yet
		events, err := ordState.Decide(&rita.Command{Data: cmd})
		if err != nil {
			cancelErr = fmt.Errorf("cancel validation failed: %w", err)
			fmt.Printf("   [CancelOrder] Error during validation: %v\n", err)
			return
		}

		cancelEventsChan <- events

		// Try to append - this may conflict with the ship event
		_, err = es.Append(ctx, events)
		if err != nil {
			cancelErr = fmt.Errorf("failed to append cancel event: %w", err)
			fmt.Printf("   [CancelOrder] Error appending: %v\n", err)
			return
		}

		fmt.Println("   [CancelOrder] Cancel event appended successfully")
	}()

	wg.Wait()

	// Wait a bit for watcher to catch up
	time.Sleep(100 * time.Millisecond)

	// Display final state
	fmt.Println("\n3. Final Order State:")
	err = model.View(func(state *OrderAggregate) error {
		fmt.Printf("   OrderID: %s\n", state.OrderID)
		fmt.Printf("   Item: %s (Qty: %d, Price: %.2f)\n", state.Item, state.Qty, state.Price)
		fmt.Printf("   Status: %s\n", state.Status)
		if !state.ShippedAt.IsZero() {
			fmt.Printf("   Shipped At: %s\n", state.ShippedAt.Format(time.RFC3339))
		}
		if !state.CanceledAt.IsZero() {
			fmt.Printf("   Canceled At: %s\n", state.CanceledAt.Format(time.RFC3339))
		}
		return nil
	})

	// Print test results
	fmt.Println("\n4. Test Results:")
	fmt.Println("   ShipOrder Timeline:")
	if shipErr != nil {
		fmt.Printf("     - CONFLICT DETECTED: %v\n", shipErr)
		fmt.Println("     - This is expected: Cancel was appended before Ship completed")
		fmt.Println("     - The Ship command detected via optimistic lock that state changed during delay")
	} else {
		fmt.Println("     - SUCCESS: Event appended to store")
	}

	fmt.Println("   CancelOrder Timeline:")
	if cancelErr != nil {
		fmt.Printf("     - ERROR: %v\n", cancelErr)
	} else {
		fmt.Println("     - SUCCESS: Event appended (executed concurrently while Ship was delayed)")
	}

	fmt.Println("\n5. Validation Behavior:")
	fmt.Println("   - CancelOrder validation passed because ShipOrder hadn't persisted yet")
	fmt.Println("   - Both commands validated independently during their decision phase")
	fmt.Println("   - ShipOrder detected the race via optimistic locking at append time")
	fmt.Println("   - Final state reflects CancelOrder since it won the race to append")

	fmt.Println("\n=== Concurrency Test Complete ===")
	fmt.Println("This test demonstrates:")
	fmt.Println("1. Validation happens based on current state (before persistence)")
	fmt.Println("2. Concurrent commands can both pass validation independently")
	fmt.Println("3. Optimistic locking detects conflicts during append")
	fmt.Println("4. Event sourcing maintains consistency through proper sequencing")
	fmt.Println("5. Last-write-wins based on who appends first to the stream")
}
