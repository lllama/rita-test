# Quick Start Guide

## Installation

No external dependencies needed - everything is embedded.

```bash
go mod download
```

## Run the Main Demo

See a live demonstration of concurrent command handling:

```bash
go run main.go
```

Expected output shows:
- PlaceOrder command executing
- ShipOrder validating and delaying 3 seconds
- CancelOrder attempting to cancel during the delay
- ShipOrder detecting conflict via optimistic lock
- Final state showing canceled order

## Run Tests

Execute comprehensive test suite:

```bash
go test -v
```

This runs:
1. **TestShipAfterCancelRace** (3.14s): Demonstrates race condition and conflict detection
2. **TestValidationFailureOnCancellation** (0.14s): Shows validation preventing invalid transitions

## How It Works - 30 Second Summary

### 1. Commands
You send commands to change state:
```go
es.DecideAndEvolve(ctx, model, &rita.Command{
    Data: &ShipOrderCmd{OrderID: "ORD-001"},
})
```

### 2. Validation
The aggregate validates the command:
```go
func (oa *OrderAggregate) Decide(cmd *rita.Command) ([]*rita.Event, error) {
    if oa.Status == "canceled" {
        return nil, fmt.Errorf("cannot ship canceled order")
    }
    return []*rita.Event{{Data: &OrderShippedEvent{}}}, nil
}
```

### 3. Persistence
Events are stored in NATS JetStream:
```go
seq, err := es.Append(ctx, events)  // Persisted atomically
```

### 4. State Update
Aggregates evolve by replaying events:
```go
func (oa *OrderAggregate) Evolve(event *rita.Event) error {
    switch e := event.Data.(type) {
    case *OrderShippedEvent:
        oa.Status = "shipped"
    }
    return nil
}
```

### 5. Conflict Detection
Concurrent commands detect conflicts via optimistic locking:
```go
event.Expect = rita.ExpectSequence(lastSeq)
_, err := es.Append(ctx, []*rita.Event{event})
// If another command modified state, err != nil
```

## Key Concepts

### Event Stream
Immutable log of all state changes:
```
[OrderPlacedEvent(ORD-001)]
    ↓
[OrderShippedEvent(ORD-001)]
    ↓
[OrderCanceledEvent(ORD-001)]  ← Last state wins
```

### Aggregate
Domain entity with validation logic:
```
OrderAggregate {
    Decide()  → Validate command, return events
    Evolve()  → Apply event to state
}
```

### Command
Request to change state (validated):
```
PlaceOrderCmd
ShipOrderCmd
CancelOrderCmd
```

### Event
Immutable fact about what happened (persisted):
```
OrderPlacedEvent
OrderShippedEvent
OrderCanceledEvent
```

## Code Examples

### Create and Ship an Order
```go
// Create model
order := &OrderAggregate{}
model := rita.NewModel(order)

// Place order
es.DecideAndEvolve(ctx, model, &rita.Command{
    Data: &PlaceOrderCmd{
        OrderID: "ORD-001",
        Item:    "Widget",
        Qty:     5,
        Price:   99.99,
    },
})

// Ship order
es.DecideAndEvolve(ctx, model, &rita.Command{
    Data: &ShipOrderCmd{OrderID: "ORD-001"},
})

// View state
model.View(func(state *OrderAggregate) error {
    fmt.Println(state.Status)  // "shipped"
    return nil
})
```

### Handle Validation Failures
```go
_, _, err := es.DecideAndEvolve(ctx, model, &rita.Command{
    Data: &CancelOrderCmd{OrderID: "ORD-001"},
})

if err != nil {
    fmt.Println(err)  // "cannot cancel order that has been shipped"
}
```

### Load Order from Event Stream
```go
// Fresh aggregate
order := &OrderAggregate{}

// Replay events
es.Evolve(ctx, order, rita.WithFilters("order.ORD-001"))

// State reconstructed
fmt.Println(order.Status)  // Matches last state before reload
```

### Watch for Real-time Updates
```go
order := &OrderAggregate{}
model := rita.NewModel(order)
watcher, _ := es.Watch(ctx, model)
defer watcher.Stop()

// Automatically updated when events arrive
es.Decide(ctx, model, cmd)
time.Sleep(100 * time.Millisecond)

model.View(func(state *OrderAggregate) error {
    fmt.Println(state.Status)  // Latest state
    return nil
})
```

## Common Commands

| Task | Command |
|------|---------|
| Run main demo | `go run main.go` |
| Run tests | `go test -v` |
| Run one test | `go test -run TestShipAfterCancelRace -v` |
| Build binary | `go build -o rita-order .` |
| Check code | `go vet ./...` |
| Format code | `go fmt ./...` |

## Project Structure

```
rita-test/
├── main.go                 # Main demo (concurrent test)
├── concurrent_test.go      # Test suite
├── examples.go             # Usage examples
├── README.md               # Feature guide
├── ARCHITECTURE.md         # Design deep dive
├── SUMMARY.md              # Project overview
├── QUICKSTART.md           # This file
├── go.mod                  # Dependencies
└── go.sum                  # Checksums
```

## Understanding the Race Condition

The main demo shows why optimistic locking matters:

```
ShipOrder                   CancelOrder             Event Store
│                           │                       │
├─ Load (seq=1) ────────────┼───────────────────────┤
│                           │                       │
├─ Validate ─────────────────┼───────────────────────┤
│ (pending → shipped)        │                       │
│                           ├─ Load (seq=1) ────────┤
│ Delay 3 seconds...        │                       │
│                           ├─ Validate ────────────┤
│                           │ (pending → canceled)   │
│                           ├─ Append ──────────────┤
│                           │ (expect=1) SUCCESS ───┤ seq=2
│                           │                       │
├─ Wake up                  │                       │
├─ Append ──────────────────┼───────────────────────┤
│ (expect=1)  ───────────────┼───────────────────────┤ ERROR!
│ CONFLICT!                  │                       │ Current is 2
│                           │                       │
Result: CancelOrder wins
```

Without optimistic locking, both would succeed, creating inconsistency!

## Extending the Application

### Add Refund Command
1. Create command and event structs
2. Add to registry
3. Implement validation in `Decide()`
4. Implement update in `Evolve()`
5. Write tests

Example:
```go
type RefundOrderCmd struct {
    OrderID string
}

type OrderRefundedEvent struct {
    OrderID string
}

// In Decide()
case *RefundOrderCmd:
    if oa.Status != "shipped" {
        return nil, fmt.Errorf("only shipped orders can be refunded")
    }
    // ...

// In Evolve()
case *OrderRefundedEvent:
    oa.Status = "refunded"
    // ...
```

## Troubleshooting

### Tests fail with connection error
- NATS server startup may be slow
- Increase retry timeout in code
- Check available system resources

### High memory usage
- Event streams are append-only
- Consider implementing snapshots
- Monitor with `go test -memprofile`

### Slow event replay
- Large event streams slow down evolution
- Use `WithAfterSequence()` to start from specific point
- Implement snapshot/projection pattern

## Next Steps

1. Read **SUMMARY.md** for project overview
2. Review **ARCHITECTURE.md** for design patterns
3. Study **main.go** for working example
4. Examine **concurrent_test.go** for test patterns
5. Try modifying **examples.go** to add custom scenarios

## Links

- [Rita GitHub](https://github.com/synadia-labs/rita)
- [NATS Documentation](https://docs.nats.io)
- [Event Sourcing Pattern](https://martinfowler.com/eaaDev/EventSourcing.html)

---

**That's it!** You now have a working event sourcing system that handles concurrent operations safely.
