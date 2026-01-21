# Rita Event Sourcing Order System

A Go application demonstrating event sourcing using the [Rita](https://github.com/synadia-labs/rita) library with an embedded NATS server. This application tests how Rita handles sequential and concurrent commands with validation.

## Overview

This application implements an order processing system with the following domain model:

- **OrderAggregate**: Represents the state of an order (pending → shipped or canceled)
- **Commands**: PlaceOrderCmd, ShipOrderCmd, CancelOrderCmd
- **Events**: OrderPlacedEvent, OrderShippedEvent, OrderCanceledEvent

## Key Features

### Domain Models

The application uses Rita's domain-driven design patterns:

- **Events**: Represent immutable facts about what happened
  - `OrderPlacedEvent`: Placed when an order is created
  - `OrderShippedEvent`: Placed when an order ships
  - `OrderCanceledEvent`: Placed when an order is canceled

- **Commands**: Represent requests to change state
  - `PlaceOrderCmd`: Creates a new order
  - `ShipOrderCmd`: Ships an order (requires order to be pending)
  - `CancelOrderCmd`: Cancels an order (cannot cancel if shipped)

- **Aggregate**: Implements `Decide` and `Evolve` interfaces
  - `Decide`: Command validation and event generation
  - `Evolve`: State transitions based on events

### Validation Logic

The `OrderAggregate.Decide()` method includes validation:

```go
// Can't cancel a shipped order
if status == "shipped" {
    return nil, fmt.Errorf("cannot cancel order that has been shipped")
}

// Can't ship a canceled order
if status == "canceled" {
    return nil, fmt.Errorf("cannot ship a canceled order")
}
```

### Concurrent Command Testing

The application tests how Rita handles concurrent commands:

1. **ShipOrder** starts with validation, then enters a 3-second delay (simulating slow processing)
2. **CancelOrder** starts after 1 second (while Ship is still delayed)
3. Both commands validate based on the current state
4. Both validations pass (since Ship hasn't persisted yet)
5. Optimistic locking detects the conflict when Ship tries to append its event
6. CancelOrder wins the race and its event is persisted
7. ShipOrder receives a sequence mismatch error

This demonstrates:
- Validation happens at decision time (before persistence)
- Concurrent commands can independently pass validation
- Optimistic locking ensures consistency
- The last command to append wins

## Project Structure

```
rita-test/
├── go.mod              # Go module definition
├── go.sum              # Dependency checksums
├── main.go             # Application code
├── README.md           # This file
```

## Dependencies

- `github.com/nats-io/nats.go`: NATS client library
- `github.com/nats-io/nats-server/v2`: Embedded NATS server
- `github.com/synadia-labs/rita`: Event sourcing library

## Running the Application

```bash
go run main.go
```

### Expected Output

The application will:

1. Start an embedded NATS server with JetStream enabled
2. Create an event store named "orders"
3. Place an order (OrderID: ORD-001)
4. Start concurrent commands:
   - ShipOrder: Validates → Delays 3s → Attempts append with optimistic lock
   - CancelOrder: Waits 1s → Validates → Appends (succeeds)
5. ShipOrder detects conflict via optimistic lock and fails
6. Final state shows the order is canceled (CancelOrder won the race)

## How Rita Handles Sequential Commands

Rita uses event sourcing with NATS JetStream to ensure consistency:

### Key Components

- **Manager**: Creates and manages EventStore instances
- **EventStore**: Persists events and provides operations
- **Model**: Wraps an Aggregate with thread-safe access
- **Watcher**: Asynchronously consumes events and updates state

### Command Flow

1. **Decide Phase**: Load current state → Validate command → Generate events
2. **Append Phase**: Write events to JetStream stream
3. **Evolve Phase**: Update model state based on events
4. **Watch Phase**: Other models receive event notifications

### Optimistic Locking

Events can include an `Expect` field for optimistic concurrency control:

```go
e.Expect = rita.ExpectSequence(lastSeq)
```

This ensures that if another command modified the entity between validation and append, the append will fail with a sequence mismatch error.

## Example: Order Cannot Be Shipped After Cancellation

To extend this example with the inverse race condition:

```go
// Both commands validate independently
ordState := &OrderAggregate{}
es.Evolve(ctx, ordState, rita.WithFilters("order.ORD-001"))

// Both pass validation if they see the same state
shipEvents, _ := ordState.Decide(&Command{Data: &ShipOrderCmd{}})
cancelEvents, _ := ordState.Decide(&Command{Data: &CancelOrderCmd{}})

// But only one can append successfully
es.Append(ctx, shipEvents)     // Succeeds
es.Append(ctx, cancelEvents)   // Fails with sequence mismatch
```

## Testing Scenarios

The application demonstrates:

1. ✅ Valid command sequence: Place → Ship
2. ✅ Valid command sequence: Place → Cancel
3. ✅ Race condition: Ship delayed + Cancel concurrent
4. ✅ Conflict detection via optimistic locking
5. ✅ State consistency despite concurrent access

To test the opposite race (Ship after Cancel), modify the timing:
- Start CancelOrder first
- ShipOrder attempts after 1 second during the 3-second cancel delay

## Key Takeaways

- **Event sourcing** provides an audit trail of all state changes
- **Validation** happens based on current state at decision time
- **Optimistic locking** ensures consistency without blocking
- **Concurrency** is handled safely through event stream sequencing
- **Rita** simplifies event sourcing by managing JetStream details
