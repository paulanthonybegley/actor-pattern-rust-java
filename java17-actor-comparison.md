# Java 17 Actor Implementations: A Comparative Analysis

This document compares the two different approaches we implemented for building actors in Java 17.

---

## Overview of Implementations

| Implementation | Location | Primary Concurrency Primitives |
|----------------|----------|--------------------------------|
| **Actor Implementation** | `actor-java/` | `BlockingQueue` + `ExecutorService` |
| **Thread Implementation** | `thread-java17/` | `Flow API` + `ExecutorService` + `StampedLock` |

---

## Architecture Comparison

### Actor Implementation (BlockingQueue)

```
┌─────────────┐     LinkedBlockingQueue      ┌─────────────┐
│   Handle    │ ─────────────────────────────▶│    Actor    │
│             │         (bounded)            │  (thread)   │
└─────────────┘                               └─────────────┘
        │                                            │
        │ CompletableFuture                           │
        ◀────────────────────────────────────────────┘
```

### Thread Implementation (Flow API)

```
┌─────────────┐     SubmissionPublisher      ┌─────────────┐
│   Handle    │ ─────────────────────────────▶│   Actor     │
│             │         (reactive)           │(Subscriber) │
└─────────────┘                               └─────────────┘
        │                                            │
        │ CompletableFuture                          │ StampedLock
        ◀────────────────────────────────────────────┤ (state)
```

---

## Component-by-Component Comparison

### 1. Message Passing

| Aspect | Actor (BlockingQueue) | Thread (Flow) |
|--------|----------------------|---------------|
| **Class** | `LinkedBlockingQueue` | `SubmissionPublisher` |
| **Type** | Pull-based (blocking) | Push-based (reactive) |
| **Backpressure** | Manual with `put()` | Built-in with `offer()` |
| **Multiple consumers** | One per queue | Multiple subscribers |
| **Default capacity** | 8 | `Flow.defaultBufferSize()` |

**Actor Example:**
```java
// Sender side
BlockingQueue<ActorMessage> queue = new LinkedBlockingQueue<>(8);
queue.put(message);  // Blocks if full
```

**Thread Example:**
```java
// Sender side
SubmissionPublisher<ActorMessage> pub = new SubmissionPublisher<>(executor, 8);
pub.offer(message, 1, TimeUnit.MILLISECONDS, (p, m) -> {
    // Backpressure handler
    return false;
});
```

### 2. Actor Implementation

| Aspect | Actor (BlockingQueue) | Thread (Flow) |
|--------|----------------------|---------------|
| **Interface** | `Runnable` | `Flow.Subscriber<T>` |
| **Loop** | `while(true) { queue.take() }` | `onNext(T item)` callback |
| **Message receipt** | `receiver.take()` | `onSubscribe()` + `onNext()` |
| **Shutdown detection** | `InterruptedException` | `onComplete()` or `onError()` |

**Actor Example:**
```java
class MyActor implements Runnable {
    private final BlockingQueue<ActorMessage> receiver;
    
    @Override
    public void run() {
        while (true) {
            try {
                ActorMessage msg = receiver.take();
                handleMessage(msg);
            } catch (InterruptedException e) {
                break;
            }
        }
    }
}
```

**Thread Example:**
```java
class MyActor implements Subscriber<ActorMessage> {
    private Subscription subscription;
    
    @Override
    public void onSubscribe(Subscription subscription) {
        this.subscription = subscription;
        subscription.request(1);  // Request first message
    }
    
    @Override
    public void onNext(ActorMessage msg) {
        handleMessage(msg);
        subscription.request(1);  // Request next message
    }
}
```

### 3. Thread Management

| Aspect | Actor (BlockingQueue) | Thread (Flow) |
|--------|----------------------|---------------|
| **Executor** | `ExecutorService` | `ExecutorService` |
| **Thread creation** | `newSingleThreadExecutor()` | `newSingleThreadExecutor()` |
| **Lifecycle** | Managed by executor | Managed by executor + subscription |
| **Daemon threads** | Yes | Yes |

Both implementations use the same thread management approach.

### 4. State Protection

| Aspect | Actor (BlockingQueue) | Thread (Flow) |
|--------|----------------------|---------------|
| **Mechanism** | Not needed (single-threaded) | `StampedLock` |
| **Lock type** | N/A | Write lock for message handling |
| **Reason** | Actor runs in single thread | May have multiple subscribers |

**Actor Example:**
```java
// No lock needed - single threaded actor
void handleMessage(ActorMessage msg) {
    nextId++;  // Safe - only one thread accesses this
    msg.respondTo.complete(nextId);
}
```

**Thread Example:**
```java
private final StampedLock lock = new StampedLock();

void onNext(ActorMessage msg) {
    long stamp = lock.writeLock();
    try {
        nextId++;
        msg.respondTo.complete(nextId);
    } finally {
        lock.unlockWrite(stamp);
    }
}
```

### 5. Request-Response Pattern

Both implementations use `CompletableFuture` for responses:

```java
// Same in both implementations
public CompletableFuture<Integer> getUniqueId() {
    CompletableFuture<Integer> response = new CompletableFuture<>();
    ActorMessage msg = ActorMessage.getUniqueId(response);
    sender.add(msg);  // or publisher.offer()
    return response;
}
```

---

## Detailed Comparison

### Pros and Cons

#### Actor Implementation (BlockingQueue)

| Pros | Cons |
|------|------|
| Simple, intuitive API | Manual backpressure handling |
| Easy to understand | No built-in flow control |
| Well-documented patterns | Must poll for multiple sources |
| Predictable behavior | No subscriber lifecycle |

#### Thread Implementation (Flow)

| Pros | Cons |
|------|------|
| Built-in backpressure | More complex API |
| Reactive push model | Subscriber lifecycle complexity |
| Multiple subscribers support | Type erasure issues |
| Subscription control (cancel/request) | Generic constraints |
| Standard reactive streams | Less flexible for some patterns |

### Performance Characteristics

| Metric | Actor | Thread |
|--------|-------|--------|
| **Memory** | Fixed queue size | Dynamic buffer |
| **Latency** | Consistent | Variable (push-based) |
| **Throughput** | High | High |
| **Backpressure** | Blocking put | offer() + handler |
| **Cancellation** | Not built-in | Subscription.cancel() |

---

## When to Use Each

### Use Actor (BlockingQueue) When:

1. **Simplicity is priority** - Easy to understand and maintain
2. **Fixed workload** - Known message rate
3. **Single consumer** - Only one actor per queue
4. **Traditional patterns** - Familiar async patterns
5. **Learning purposes** - Educational scenarios

### Use Thread (Flow) When:

1. **Backpressure is critical** - System may overwhelm actor
2. **Reactive architecture** - Building reactive systems
3. **Multiple subscribers** - One publisher, multiple actors
4. **Flow control needed** - Need to pause/cancel processing
5. **Modern Java patterns** - Working with reactive streams

---

## Shared Concepts

Both implementations share these fundamental patterns:

1. **Handle Pattern** - Shared reference to send messages
2. **Message Enums** - Different message types
3. **CompletableFuture** - For request-response
4. **ExecutorService** - For thread management
5. **Graceful Shutdown** - Clean termination

---

## Code Comparison Example

### Basic Actor Creation

**Actor Implementation:**
```java
public class MyActorHandle {
    private final BlockingQueue<ActorMessage> sender;
    private final ExecutorService executor;

    public MyActorHandle() {
        BlockingQueue<ActorMessage> queue = new LinkedBlockingQueue<>(8);
        this.sender = queue;
        this.executor = Executors.newSingleThreadExecutor();
        this.executor.execute(new MyActor(queue));
    }
}
```

**Thread Implementation:**
```java
public class MyActorHandle {
    private final SubmissionPublisher<ActorMessage> publisher;
    private final ExecutorService executor;

    public MyActorHandle() {
        this.executor = Executors.newSingleThreadExecutor();
        this.publisher = new SubmissionPublisher<>(executor, 8);
        this.publisher.subscribe(new MyActor());
    }
}
```

---

## Migration Path

Migrating between implementations:

| From | To | Changes Needed |
|------|-----|----------------|
| Actor | Thread | Replace `BlockingQueue` with `SubmissionPublisher`, implement `Subscriber` |
| Thread | Actor | Replace `Subscriber` with `Runnable`, use `BlockingQueue.take()` |

---

## Summary Table

| Feature | Actor (BlockingQueue) | Thread (Flow) |
|---------|----------------------|---------------|
| **API Style** | Pull-based | Push-based |
| **Backpressure** | Manual | Built-in |
| **Complexity** | Lower | Higher |
| **Flexibility** | Moderate | Higher |
| **Best For** | Simple cases, learning | Production reactive systems |

---

## Conclusion

Both implementations are valid approaches to building actor-based systems in Java 17:

- **Actor (BlockingQueue)**: Best for simplicity, learning, and straightforward use cases
- **Thread (Flow)**: Best for production systems requiring backpressure, reactive patterns, and flow control

The choice depends on your specific requirements. For learning purposes, start with the Actor implementation. For production reactive systems, consider the Thread implementation.
