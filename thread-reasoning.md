# Java 17 Thread Implementation: Reasoning and Options

This document explains the different concurrency approaches considered for implementing the actor pattern in Java 17.

---

## Overview

When implementing the actor pattern in Java 17 without external dependencies, we have several native concurrency options:

1. **BlockingQueue + ExecutorService** (our original implementation)
2. **Flow API (java.util.concurrent.Flow)** + ExecutorService
3. **StampedLock** for fine-grained locking
4. **CompletableFuture** for async responses

---

## Option 1: BlockingQueue + ExecutorService (Original)

This was our first implementation using traditional Java concurrency.

| Aspect | Details |
|--------|---------|
| **Message Channel** | `LinkedBlockingQueue<T>` |
| **Actor Thread** | `ExecutorService.newSingleThreadExecutor()` |
| **Response** | `CompletableFuture<T>` |
| **Pros** | Simple, well-understood, predictable |
| **Cons** | Manual polling for multiple channels |

---

## Option 2: Flow API (Java 9+ Reactive Streams)

The Java Flow API provides a standardized reactive streams implementation.

### Key Classes Used

| Class | Purpose |
|-------|---------|
| `SubmissionPublisher<T>` | Acts as the message producer (pub/sub) |
| `Flow.Subscriber<T>` | Interface for receiving messages |
| `Flow.Subscription` | Control flow (request/cancel) |
| `Flow.defaultBufferSize()` | Default buffer capacity |

### Implementation

- **Message Channel**: `SubmissionPublisher<T>` - implements `Publisher<T>`
- **Actor**: implements `Flow.Subscriber<T>` - receives messages via callbacks
- **Response**: Still uses `CompletableFuture<T>` for request-response

### Pros

1. **Backpressure built-in**: The `offer()` method with timeout handles backpressure
2. **Standardized**: Part of Java SE (java.util.concurrent.Flow)
3. **Reactive**: Push-based rather than poll-based
4. **Subscription control**: `request(n)` controls flow, `cancel()` stops
5. **No external dependencies**: Pure JDK

### Cons

1. **More complex API**: Requires understanding Subscriber lifecycle
2. **Type erasure issues**: Generic type constraints can be tricky
3. **Less flexible** than BlockingQueue for some patterns

---

## Option 3: StampedLock (Optimistic Read/Write)

`StampedLock` provides optimistic read locking that's more performant than `ReentrantReadWriteLock`.

### When to Use

- **Shared state** that needs thread-safe read/write
- **Read-heavy workloads** where writes are infrequent
- **Optimistic scenarios** where contention is low

### Implementation in Our Code

We used `StampedLock` in the actor's `handleMessage` method:

```java
private final StampedLock lock = new StampedLock();

void handleMessage(ActorMessage msg) {
    long stamp = lock.writeLock();
    try {
        // modify state
    } finally {
        lock.unlockWrite(stamp);
    }
}
```

### Why StampedLock vs ReentrantReadWriteLock

| Aspect | StampedLock | ReentrantReadWriteLock |
|--------|-------------|----------------------|
| **Optimistic reads** | Yes | No |
| **Performance** | Better | Good |
| **Non-reentrant** | Yes | Yes (read locks can be held by multiple readers) |
| **API complexity** | Higher | Lower |

---

## Option 4: CompletableFuture for Responses

We use `CompletableFuture` for request-response pattern because:

1. **Unbounded**: Can't deadlock unlike bounded channels
2. **Async**: Doesn't block the sending thread
3. **Familiar API**: `.thenApply()`, `.get()`, etc.
4. **Exception handling**: `.exceptionally()` for error cases

### Why Not Use Flow for Responses?

Flow's `Subscriber` is pull-based for controlling backpressure. For request-response, we need:
- Immediate return of a future
- Ability to await the result
- Timeout handling

This is exactly what `CompletableFuture` provides.

---

## Final Implementation Choices

### What We Implemented

1. **Flow API** for message passing
   - `SubmissionPublisher` for sending messages
   - `Flow.Subscriber` for receiving messages
   - Backpressure handled via `offer()` with timeout

2. **ExecutorService** for actor threads
   - `newSingleThreadExecutor()` per actor
   - Clean shutdown via `shutdownNow()`

3. **StampedLock** for actor state
   - Write lock for handling messages
   - Ensures thread-safe state modifications

4. **CompletableFuture** for responses
   - Request-response pattern
   - Deadlock prevention in cycles

### Why This Combination Works

- **Flow**: Handles message flow with backpressure natively
- **ExecutorService**: Provides the thread for each actor
- **StampedLock**: Protects actor's internal state efficiently
- **CompletableFuture**: Handles request-response without deadlock

---

## Comparison Table

| Pattern | BlockingQueue | Flow API |
|---------|---------------|----------|
| **Backpressure** | Manual (put vs offer) | Built-in (offer with handler) |
| **Multiple sources** | Poll loop | `tokio::select!` equivalent needed |
| **Lifecycle** | Thread runs forever | Subscriber callbacks |
| **Cancellation** | Not built-in | `Subscription.cancel()` |
| **Memory** | Fixed capacity | Dynamic buffer |

---

## Key Learnings

1. **Flow API is not a full replacement for actors** - It provides pub/sub, not the actor model
2. **Combining approaches is common** - Use Flow for messaging, StampedLock for state, CompletableFuture for responses
3. **No single "right answer"** - The best approach depends on your specific requirements

---

## References

- [JEP 403: Reactive Streams](https://openjdk.org/jeps/403)
- [Java Flow API Documentation](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/util/concurrent/Flow.html)
- [StampedLock Javadoc](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/util/concurrent/locks/StampedLock.html)
- [CompletableFuture Javadoc](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/util/concurrent/CompletableFuture.html)
