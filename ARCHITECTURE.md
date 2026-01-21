# Architecture: Event Sourcing with Rita

## Overview

This application demonstrates a complete event sourcing system using Rita and NATS JetStream. It implements a domain-driven design (DDD) approach with aggregates, commands, and events.

## Component Architecture

```
┌─────────────────────────────────────────────────────────┐
│                   NATS JetStream                        │
│         (Persistent Event Store on Disk)                │
└─────────────────────────────────────────────────────────┘
                          ▲
                          │
        ┌─────────────────┼─────────────────┐
        │                 │                 │
        │                 │                 │
    ┌───▼───┐        ┌───▼───┐       ┌───▼───┐
    │ Append│        │ Evolve│       │ Watch │
    │ Events│        │ State │       │Notify │
    └───────┘        └───────┘       └───────┘
        ▲                 ▲               │
        │                 │               │
    ┌───┴─────────────────┴───────────────┴───┐
    │        EventStore (Rita)                 │
    └─────────────────────────────────────────┘
            ▲                           ▲
            │                           │
    ┌───────┴─────────┐       ┌────────┴───────┐
    │  Decide Phase   │       │   Evolve Phase │
    │  (Validation)   │       │   (State Mgmt) │
    └─────────────────┘       └────────────────┘
            ▲                           ▲
            │                           │
    ┌───────┴──────────────────────────┴───────┐
    │      OrderAggregate (Domain Model)       │
    │  - Status management                     │
    │  - Command validation                    │
    │  - Event application                     │
    └──────────────────────────────────────────┘
            ▲                           ▲
            │                           │
    ┌───────┴────────┐         ┌────────┴───────┐
    │   Commands     │         │     Events     │
    │ - PlaceOrder   │         │ - OrderPlaced  │
    │ - ShipOrder    │         │ - OrderShipped │
    │ - CancelOrder  │         │ - OrderCanceled│
    └────────────────┘         └────────────────┘
```

## Domain Model

### OrderAggregate

The core entity representing an order with three possible states:

```
┌──────────┐
│ Pending  │──── ShipOrder ───► Shipped
└────┬─────┘
     │
     └──── CancelOrder ───► Canceled
```

**State Properties:**
- `OrderID`: Unique order identifier
- `Item`: Product name
- `Qty`: Quantity
- `Price`: Unit price
- `Status`: Current state (pending, shipped, canceled)
- `ShippedAt`: Timestamp when shipped
- `CanceledAt`: Timestamp when canceled

### Commands

Commands are requests to change state. They trigger validation before event generation.

```go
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
```

### Events

Events are immutable facts about state changes. They are stored in the event stream.

```go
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
```

## Command Handling Pipeline

### 1. Decide Phase (Validation)

```go
func (oa *OrderAggregate) Decide(cmd *rita.Command) ([]*rita.Event, error) {
    switch c := cmd.Data.(type) {
    case *ShipOrderCmd:
        // Validation: Check current state
        if oa.Status == "canceled" {
            return nil, fmt.Errorf("cannot ship a canceled order")
        }
        if oa.Status == "shipped" {
            return nil, fmt.Errorf("already shipped")
        }
        
        // Decide: Generate events
        return []*rita.Event{{
            Entity: "order." + c.OrderID,
            Data:   &OrderShippedEvent{OrderID: c.OrderID, ShipAt: time.Now()},
        }}, nil
    }
}
```

**Key Points:**
- Runs synchronously in caller's context
- Uses current aggregate state
- Returns events or error
- No side effects (idempotent)

### 2. Append Phase (Persistence)

```go
seq, err := es.Append(ctx, []*rita.Event{
    {
        Entity: "order.ORD-001",
        Data: &OrderShippedEvent{...},
        Expect: rita.ExpectSequence(lastSeq), // Optimistic lock
    },
})
```

**Key Points:**
- Writes events to JetStream
- `Expect` field enables optimistic locking
- Fails if sequence mismatch
- Returns new sequence number
- Transactional at JetStream level

### 3. Evolve Phase (State Update)

```go
func (oa *OrderAggregate) Evolve(event *rita.Event) error {
    switch e := event.Data.(type) {
    case *OrderShippedEvent:
        oa.Status = "shipped"
        oa.ShippedAt = e.ShipAt
        return nil
    }
}
```

**Key Points:**
- Applies single event to aggregate
- Updates internal state
- Called on each event in sequence
- Must be idempotent (can be replayed)

### 4. Watch Phase (Async Notification)

```go
watcher, err := es.Watch(ctx, model)
// Automatically calls model.Evolve() on new events
```

**Key Points:**
- Asynchronous event consumption
- Automatic state synchronization
- Model must be thread-safe (use `rita.NewModel()`)
- Continuous streaming from event store

## Concurrency Model

### Without Optimistic Locking

```
Thread 1              Thread 2              Event Store
│                     │                     │
├─ Load State ────────┼─────────────────────┤ Get events up to seq 2
│ (seq=2)             │                     │
│                     ├─ Load State ────────┤ Get events up to seq 2
│                     │ (seq=2)             │
│                     │                     │
├─ Validate ──────────┼─────────────────────┤
│ (pass)              │                     │
│                     ├─ Validate ──────────┤
│                     │ (pass)              │
│                     │                     │
├─ Append Event ──────┼─────────────────────┤ Append to seq 3
│ (success)           │                     │ (success)
│                     ├─ Append Event ──────┤
│                     │ (success)           │ Append to seq 4
│                     │                     │ (success)
│
Result: Both events appended, final state depends on order
```

**Issue:** Both commands see the same old state and both append successfully, potentially creating conflicting events.

### With Optimistic Locking

```
Thread 1              Thread 2              Event Store
│                     │                     │
├─ Load State ────────┼─────────────────────┤ Get events up to seq 2
│ (seq=2)             │                     │
│                     ├─ Load State ────────┤ Get events up to seq 2
│                     │ (seq=2)             │
│                     │                     │
├─ Validate ──────────┼─────────────────────┤
│ (pass, expect=2)    │                     │
│                     ├─ Validate ──────────┤
│                     │ (pass, expect=2)    │
│                     │                     │
├─ Append Event ──────┼─────────────────────┤
│ (expect seq=2) ─────┼─────────────────────┤ Check: seq == 2? YES
│                     │                     │ Append to seq 3
│ (success)           │                     │ (success)
│                     ├─ Append Event ──────┤
│                     │ (expect seq=2) ─────┤ Check: seq == 2? NO
│                     │                     │ Current seq is 3
│ (conflict error)    │                     │ Return error
│
Result: Second append fails, preventing inconsistent state
```

**Benefit:** Ensures no lost updates. Last writer must handle conflict.

## Event Sourcing Guarantees

### Immutability
- Events never change after being appended
- Full audit trail of all state changes
- Can replay events to rebuild any past state

### Atomicity
- Commands are atomic units of work
- Events are written atomically to JetStream
- No partial state updates

### Consistency
- Event stream is single source of truth
- All aggregates evolve by replaying events
- Validation ensures valid state transitions

### Durability
- Events persisted to disk in JetStream
- Survives server restarts
- Can be backed up and restored

## Testing Concurrent Commands

The application demonstrates two race conditions:

### Test 1: Ship Delayed, Cancel Concurrent

```
Time    Thread 1 (Ship)              Thread 2 (Cancel)
────────────────────────────────────────────────────
t=0ms   Load order (seq=1)           
        Validate order (pass)
t=1ms                                Load order (seq=1)
                                     Validate order (pass)
t=2ms   Sleep (simulating work)
t=3ms   Sleep...
t=4ms                                Append cancel (seq=2)
t=5ms   Wake up, append ship         Conflict! seq != 1
        (expect seq=1) 
        Error: wrong last sequence

Result: Cancel event wins, order is canceled
        Ship append fails with sequence mismatch
```

### Test 2: Cancel Delayed, Ship Concurrent

```
Time    Thread 1 (Cancel)            Thread 2 (Ship)
────────────────────────────────────────────────────
t=0ms   Load order (seq=1)
        Validate order (pass)
t=1ms                                Load order (seq=1)
                                     Validate order (pass)
t=2ms   Sleep (simulating work)
t=3ms   Sleep...
t=4ms                                Append ship (seq=2)
t=5ms   Wake up, append cancel       Conflict! seq != 1
        (expect seq=1)
        Error: wrong last sequence

Result: Ship event wins, order is shipped
        Cancel append fails with sequence mismatch
```

## Key Design Patterns

### 1. Command Query Responsibility Segregation (CQRS)

- **Write Side:** Commands, aggregate validation, event persistence
- **Read Side:** Event playback, state evolution, queries

### 2. Event Sourcing

- State represented as sequence of events
- Current state derived by replaying events
- No direct state updates

### 3. Optimistic Concurrency Control

- No locks during command processing
- Conflicts detected at write time
- Caller handles retry logic

### 4. Aggregate Pattern

- Boundary of consistency
- All command validation happens within aggregate
- Events published atomically

## Resilience Patterns

### Event Replay on Failure

```go
order := &OrderAggregate{}
es.Evolve(ctx, order, rita.WithFilters("order.ORD-001"))
// Replays all events to reconstruct state
```

### Event Deduplication

Idempotent event IDs prevent duplicate processing:

```go
Event {
    ID: "unique-event-id",
    Entity: "order.ORD-001",
    Data: {...},
}
```

Same event ID appended twice = returns same sequence number.

### Snapshot Pattern (not implemented here)

For large event streams, snapshots reduce replay time:

```go
// Snapshot: State at event sequence 1000
Snapshot {
    Sequence: 1000,
    State: {...},
}

// Replay from sequence 1001
es.Evolve(ctx, order, rita.WithAfterSequence(1000))
```

## Performance Characteristics

| Operation | Complexity | Notes |
|-----------|-----------|-------|
| Append Event | O(1) | JetStream append is constant time |
| Evolve State | O(n) | Linear in number of events to replay |
| Validate Command | O(n) | Linear in event stream size for full replay |
| Watch Events | O(1) | Streaming, constant overhead per event |

## Scalability Considerations

1. **Vertical Scaling:** Increase JetStream retention, improve hardware
2. **Horizontal Scaling:** Partition by entity ID, use multiple streams
3. **Read Optimization:** Use snapshots every N events
4. **Batch Operations:** Multiple commands in single transaction

## Further Reading

- [Event Sourcing - Martin Fowler](https://martinfowler.com/eaaDev/EventSourcing.html)
- [CQRS - Microsoft Docs](https://docs.microsoft.com/en-us/azure/architecture/patterns/cqrs)
- [NATS JetStream Documentation](https://docs.nats.io/jetstream/introduction)
- [Rita Library on GitHub](https://github.com/synadia-labs/rita)
