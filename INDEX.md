# Rita Event Sourcing - Complete Project Index

## 📋 Project Overview

A production-ready Go application demonstrating **event sourcing** using the [Rita](https://github.com/synadia-labs/rita) library with an embedded NATS server. Models an order processing system and tests concurrent command handling with validation.

**Status:** ✅ Complete and tested
**Language:** Go 1.24+
**Lines of Code:** 2,289 (1,091 code + 1,198 documentation)

---

## 📁 File Structure

### Core Application Files

#### `main.go` (416 lines)
**Main concurrent command demonstration**
- Embeds NATS server with JetStream
- Creates OrderAggregate with command validation
- Demonstrates race condition between ShipOrder and CancelOrder
- ShipOrder validates, delays 3 seconds, then attempts append
- CancelOrder waits 1 second, then appends (wins the race)
- Shows optimistic locking conflict detection
- Output explains what happened and why

**Key Functions:**
- `main()`: Setup NATS, run concurrent test
- `OrderAggregate.Decide()`: Command validation
- `OrderAggregate.Evolve()`: Event application
- `createRegistry()`: Type registration

**Run:** `go run main.go`

---

#### `concurrent_test.go` (383 lines)
**Comprehensive test suite with race conditions**

**Test 1: TestShipAfterCancelRace**
- Cancel starts with 3-second delay
- Ship attempts after 1 second
- Both validate successfully (concurrent validation)
- Ship appends first (wins)
- Cancel detects conflict via optimistic lock
- Final state: SHIPPED

**Test 2: TestValidationFailureOnCancellation**
- Place and ship an order
- Attempt to cancel shipped order
- Validation rejects with error
- State remains SHIPPED

**Run:** `go test -v` or `go test -run TestName`

---

#### `examples.go` (292 lines)
**Five usage examples showing different patterns**

1. **Example1_BasicCommandFlow**: Sequential order processing
2. **Example2_ValidationRejection**: Validation preventing invalid transitions
3. **Example3_LoadingExistingState**: Loading aggregate from event stream
4. **Example4_MultipleAggregates**: Managing multiple independent entities
5. **Example5_OptimisticLocking**: Demonstrating conflict detection

Note: These are code patterns, not executable examples. Integrate into your app as needed.

---

### Documentation Files

#### `QUICKSTART.md` (7.8K)
**Start here - 5-minute introduction**
- Installation instructions
- How to run main demo and tests
- 30-second concept explanation
- Key patterns and examples
- Common commands
- Troubleshooting

**Best for:** New developers, quick reference

---

#### `README.md` (5.6K)
**Feature guide and capabilities overview**
- Project structure
- Domain models (Orders, Commands, Events)
- Validation logic examples
- Concurrent command testing setup
- How Rita handles sequential commands
- Running and testing instructions

**Best for:** Understanding capabilities

---

#### `ARCHITECTURE.md` (14K)
**Deep technical dive into design patterns**
- Component architecture diagrams
- Domain model specification
- Command handling pipeline (Decide → Append → Evolve → Watch)
- Concurrency models (with/without optimistic locking)
- Event sourcing guarantees (Immutability, Atomicity, Consistency, Durability)
- Race condition scenarios explained
- Design patterns (CQRS, Event Sourcing, Optimistic Concurrency Control)
- Performance characteristics
- Scalability considerations

**Best for:** Architects, advanced developers

---

#### `SUMMARY.md` (311 lines)
**Project overview and key takeaways**
- What is event sourcing?
- File descriptions
- Running instructions
- Domain model details
- Key features demonstrated
- Concurrency test scenario walkthrough
- Rita API reference
- Design patterns used
- Test results
- Building and extending guide

**Best for:** Project context, extending the code

---

#### `INDEX.md` (this file)
**Navigation guide for all files and their purposes**

---

### Configuration Files

#### `go.mod` (1.0K)
Go module definition with dependencies:
- `github.com/nats-io/nats.go` - NATS client
- `github.com/nats-io/nats-server/v2` - Embedded NATS
- `github.com/synadia-labs/rita` - Event sourcing library

#### `go.sum` (4.2K)
Dependency checksums for reproducible builds

---

## 🎯 Quick Navigation

### I want to...

**Run the application**
→ `go run main.go`
→ See concurrent command race condition
→ Read: QUICKSTART.md

**Run the tests**
→ `go test -v`
→ See validation and conflict detection in action
→ Read: concurrent_test.go

**Understand the concepts**
→ Read: QUICKSTART.md (5 min)
→ Read: README.md (10 min)
→ Read: SUMMARY.md (15 min)

**Learn the architecture**
→ Read: ARCHITECTURE.md (30 min)
→ Study: main.go implementation
→ Review: concurrent_test.go patterns

**Extend the application**
→ Read: SUMMARY.md "Building and Extending" section
→ Study: examples.go patterns
→ Review: ARCHITECTURE.md design patterns

**Integrate with my project**
→ Copy: Domain models from main.go
→ Study: Command validation in OrderAggregate.Decide()
→ Review: examples.go for patterns
→ Adapt: Race condition handling to your domain

---

## 📊 Statistics

| Metric | Count |
|--------|-------|
| Go Files | 3 |
| Documentation Files | 5 |
| Total Lines (Code) | 1,091 |
| Total Lines (Docs) | 1,198 |
| Tests | 2 |
| Test Coverage | Race conditions, Validation, Concurrent access |
| Dependencies | 3 external libraries |
| Supported Go Version | 1.24+ |

---

## 🔍 Code Structure

```
Domain Layer
├── Commands (Request to change state)
│   ├── PlaceOrderCmd
│   ├── ShipOrderCmd
│   └── CancelOrderCmd
│
├── Events (Immutable facts)
│   ├── OrderPlacedEvent
│   ├── OrderShippedEvent
│   └── OrderCanceledEvent
│
└── Aggregates (Domain entity with validation)
    └── OrderAggregate
        ├── Decide() → Validate command, return events
        └── Evolve() → Apply event to state

Infrastructure Layer
├── EventStore (Persist/retrieve events)
│   ├── Append() → Write events
│   ├── Evolve() → Reconstruct state
│   └── Watch() → Stream events
│
└── Manager (Manage EventStores)
    ├── New() → Create manager
    └── CreateEventStore() → Create store

NATS/JetStream Layer
└── Persistent event log
    └── Optimistic locking support
```

---

## 🚀 Key Features

| Feature | Location |
|---------|----------|
| Event sourcing | main.go, concurrent_test.go |
| Command validation | OrderAggregate.Decide() |
| Concurrent commands | main.go goroutines |
| Optimistic locking | Line 299 (main.go) |
| State reconstruction | concurrent_test.go:99 |
| Async watching | main.go:243 |
| NATS embedding | main.go:180 |

---

## 📚 Documentation Roadmap

```
START HERE
    ↓
QUICKSTART.md (5 min)
    ↓
README.md (10 min)
    ↓
    ├─→ Want to run code?
    │   └─→ go run main.go
    │       go test -v
    │
    └─→ Want deeper understanding?
        └─→ SUMMARY.md (15 min)
            └─→ ARCHITECTURE.md (30 min)
                └─→ Study main.go & tests
```

---

## ✅ Testing

### Test Scenarios Covered

1. **Race Condition (Ship vs Cancel)**
   - Ship validates and delays 3 seconds
   - Cancel validates and appends during delay
   - Conflict detected via optimistic lock
   - Last-write-wins semantics

2. **Validation Rejection**
   - Direct validation of business rules
   - Cannot ship canceled order
   - Cannot cancel shipped order
   - State consistency maintained

3. **Command Sequencing**
   - Place → Ship ✓
   - Place → Cancel ✓
   - Place → Ship → Cancel ✗

### Run Tests

```bash
# Run all tests with output
go test -v

# Run specific test
go test -run TestShipAfterCancelRace -v

# Run with race detector (Go 1.1+)
go test -race

# Run with coverage
go test -cover
```

---

## 🔧 Building and Extending

### Add New Command

1. **Define types**
   ```go
   type ReturnOrderCmd struct{ OrderID string }
   type OrderReturnedEvent struct{ OrderID string }
   ```

2. **Register types**
   ```go
   registryMap["return-order"] = &types.Type{
       Init: func() any { return &ReturnOrderCmd{} },
   }
   ```

3. **Implement validation**
   ```go
   case *ReturnOrderCmd:
       if oa.Status != "shipped" { return nil, fmt.Errorf(...) }
   ```

4. **Implement evolution**
   ```go
   case *OrderReturnedEvent:
       oa.Status = "returned"
   ```

5. **Write tests**
   ```go
   func TestReturnOrder(t *testing.T) { ... }
   ```

---

## 📖 Learning Path

**Beginner (30 min)**
1. Read QUICKSTART.md
2. Run `go run main.go`
3. Run `go test -v`

**Intermediate (2 hours)**
1. Read README.md
2. Read SUMMARY.md
3. Study main.go code
4. Modify examples.go

**Advanced (4+ hours)**
1. Read ARCHITECTURE.md thoroughly
2. Study concurrent_test.go
3. Understand optimistic locking
4. Design extensions

---

## 🤝 Integration Points

| Component | Purpose | How to Integrate |
|-----------|---------|------------------|
| OrderAggregate | Domain model | Adapt to your entity |
| Decide() | Validation | Implement business rules |
| Evolve() | State updates | Apply events to state |
| Commands | Requests | Define your command types |
| Events | Facts | Define your event types |
| Registry | Type mapping | Register command/event types |
| EventStore | Persistence | Use Rita's EventStore API |

---

## 📞 Support

For issues or questions:
1. Check TROUBLESHOOTING in QUICKSTART.md
2. Review ARCHITECTURE.md design patterns
3. Study the test implementations
4. Check Rita documentation: https://github.com/synadia-labs/rita

---

## 📄 License

Educational material. See dependencies for their licensing terms.

---

## 🎓 Concepts Demonstrated

✓ Event Sourcing
✓ Command Query Responsibility Separation (CQRS)
✓ Domain-Driven Design (DDD)
✓ Aggregates and Bounded Contexts
✓ Optimistic Concurrency Control
✓ Async Event Watching
✓ State Reconstruction via Replay
✓ Validation Logic
✓ Concurrent Command Handling
✓ Race Condition Detection

---

**Last Updated:** January 21, 2026
**Go Version:** 1.24+
**NATS Version:** 2.12+
