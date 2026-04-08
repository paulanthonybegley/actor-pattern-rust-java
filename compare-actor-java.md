# A Comprehensive Educational Guide: Java 17 Actor Implementations

## A Deep Dive into Semantics, Syntax, and Programming Philosophy

---

## Table of Contents

1. [Introduction](#introduction)
2. [The Two Philosophies](#the-two-philosophies)
3. [Semantic Differences](#semantic-differences)
4. [Syntax Comparison](#syntax-comparison)
5. [Code Style and Patterns](#code-style-and-patterns)
6. [Thread Safety and Concurrency](#thread-safety-and-concurrency)
7. [Backpressure and Flow Control](#backpressure-and-flow-control)
8. [Error Handling and Recovery](#error-handling-and-recovery)
9. [Performance Characteristics](#performance-characteristics)
10. [When to Use Each](#when-to-use-each)
11. [Summary and Recommendations](#summary-and-recommendations)

---

## 1. Introduction

This guide provides a comprehensive comparison between two fundamentally different approaches to implementing the actor pattern in Java 17:

- **Actor Implementation** (`actor-java/`): Uses `BlockingQueue` + `ExecutorService`
- **Thread Implementation** (`thread-java17/`): Uses `Flow` API + `ExecutorService` + `StampedLock`

Both implementations achieve the same goal—isolated concurrent actors that communicate via message passing—but they embody different programming philosophies.

---

## 2. The Two Philosophies

### Actor Implementation: "Pull-Based" Philosophy

```
┌─────────────┐     take()     ┌─────────────┐
│   Handle    │ ◀────────────│    Actor    │
│             │   (blocking)  │  (Runnable) │
└─────────────┘               └─────────────┘
        │                            │
        │ put()                      │ run()
        ▼                            ▼
┌─────────────┐               ┌─────────────┐
│   Queue     │               │    Thread   │
│ (buffer)    │               │ (executor)  │
└─────────────┘               └─────────────┘
```

**Core Concept:** The actor actively pulls messages from a queue. It owns its loop and controls when it processes.

```java
// Actor Implementation - The Loop
while (true) {
    ActorMessage msg = receiver.take();  // Blocks until message arrives
    handleMessage(msg);
}
```

### Thread Implementation: "Push-Based" Philosophy

```
┌─────────────┐     offer()    ┌─────────────┐
│   Handle    │ ─────────────▶│    Actor    │
│             │   (reactive)   │ (Subscriber)│
└─────────────┘               └─────────────┘
        │                            │
        │ request()                  │ onNext()
        │                            ▼
┌─────────────┐               ┌─────────────┐
│  Publisher  │               │ Subscription│
│  (buffer)   │               │   (control) │
└─────────────┘               └─────────────┘
```

**Core Concept:** Messages are pushed to the actor via callbacks. The actor responds to events rather than controlling the loop.

```java
// Thread Implementation - The Callbacks
@Override
public void onNext(ActorMessage msg) {
    handleMessage(msg);
    subscription.request(1);  // Ask for next message
}
```

---

## 3. Semantic Differences

### 3.1 Message Definition

#### Actor Implementation: Sealed Interfaces + Records

```java
// actor-java/src/main/java/com/actor/demo/ActorMessage.java
public sealed interface ActorMessage permits 
    ActorMessage.GetUniqueId,
    ActorMessage.Increment,
    ActorMessage.SetValue,
    ActorMessage.GetValue {

    record GetUniqueId(CompletableFuture<Integer> respondTo) implements ActorMessage {}
    record Increment(CompletableFuture<Integer> respondTo) implements ActorMessage {}
    record SetValue(int value, CompletableFuture<Void> respondTo) implements ActorMessage {}
    record GetValue(CompletableFuture<Integer> respondTo) implements ActorMessage {}
}
```

**Semantic Meaning:**
- Each message type is a distinct type
- Pattern matching with `instanceof` is exhaustive
- Compiler enforces completeness

**Pros:**
- Type safety guaranteed at compile time
- IDE autocomplete for each message type
- Clear documentation of all message types

**Cons:**
- More verbose code
- Requires Java 17 sealed types
- Record serialization may be complex

#### Thread Implementation: Class with Enum

```java
// thread-java17/src/main/java/com/actor/demo/ActorMessage.java
public class ActorMessage {
    public enum Type { 
        GET_UNIQUE_ID, 
        INCREMENT, 
        SET_VALUE, 
        GET_VALUE 
    }
    
    public final Type type;
    public final CompletableFuture<Integer> respondTo;
    public final int value;
    
    private ActorMessage(Type type, CompletableFuture<Integer> respondTo, int value) {
        this.type = type;
        this.respondTo = respondTo;
        this.value = value;
    }
    
    public static ActorMessage getUniqueId(CompletableFuture<Integer> respondTo) {
        return new ActorMessage(Type.GET_UNIQUE_ID, respondTo, 0);
    }
    // ... other factory methods
}
```

**Semantic Meaning:**
- Single class with state-based differentiation
- Runtime type checking via enum
- Factory methods encapsulate construction

**Pros:**
- Simpler class hierarchy
- Flexible state management
- Easier to extend with new fields

**Cons:**
- No compile-time exhaustiveness checking
- Runtime errors possible for invalid states
- More manual validation needed

---

### 3.2 Actor Loop Semantics

#### Actor Implementation: Infinite Loop with Blocking Take

```java
// actor-java/src/main/java/com/actor/demo/MyActor.java (lines 44-60)
@Override
public void run() {
    tracer.traceLifecycle(actorName, "Started");
    
    while (true) {
        try {
            ActorMessage msg = receiver.take();  // Blocks indefinitely
            tracer.traceMessage(actorName, "Received " + msg.getClass().getSimpleName());
            handleMessage(msg);
        } catch (InterruptedException e) {
            tracer.traceLifecycle(actorName, "Interrupted - shutting down");
            break;
        }
    }
    
    tracer.traceLifecycle(actorName, "Stopped");
}
```

**Semantic Behavior:**
- `take()` blocks until a message is available
- No CPU consumption while waiting
- Interruption triggers graceful shutdown

#### Thread Implementation: Callback-Based Processing

```java
// thread-java17/src/main/java/com/actor/demo/MyActor.java (lines 20-58)
@Override
public void onSubscribe(Subscription subscription) {
    this.subscription = subscription;
    tracer.traceLifecycle("MyActor-" + instanceId, "Subscribed to channel");
    subscription.request(1);  // Initial request
}

@Override
public void onNext(ActorMessage msg) {
    // Process message
    handleMessage(msg);
    subscription.request(1);  // Request next message
}
```

**Semantic Behavior:**
- Messages are pushed to `onNext()`
- Actor explicitly requests more messages
- Backpressure naturally flows through `request()`

---

## 4. Syntax Comparison

### 4.1 Handle Creation

#### Actor Implementation
```java
public MyActorHandle() {
    BlockingQueue<ActorMessage> queue = new LinkedBlockingQueue<>(8);
    this.sender = queue;
    this.executor = Executors.newSingleThreadExecutor();
    this.executor.execute(new MyActor(queue));
}
```

**Syntax Characteristics:**
- Direct instantiation of queue
- Constructor injection of queue into actor
- Simple one-line actor startup

#### Thread Implementation
```java
public MyActorHandle() {
    this.executor = Executors.newSingleThreadExecutor();
    this.publisher = new SubmissionPublisher<>(executor, Flow.defaultBufferSize());
    MyActor actor = new MyActor();
    publisher.subscribe(actor);
}
```

**Syntax Characteristics:**
- Publisher creation with buffer size
- Separate subscription step
- More configuration options available

### 4.2 Sending Messages

#### Actor Implementation
```java
public CompletableFuture<Integer> getUniqueId() {
    CompletableFuture<Integer> response = new CompletableFuture<>();
    ActorMessage msg = new ActorMessage.GetUniqueId(response);
    sender.add(msg);  // Non-blocking add
    return response;
}
```

#### Thread Implementation
```java
public CompletableFuture<Integer> getUniqueId() {
    CompletableFuture<Integer> response = new CompletableFuture<>();
    ActorMessage msg = ActorMessage.getUniqueId(response);
    
    publisher.offer(msg, 1, TimeUnit.MILLISECONDS, (p, m) -> {
        tracer.traceError("MyActor-" + instanceId, "Backpressure", new Exception("Queue full"));
        return false;
    });
    
    return response;
}
```

**Key Difference:**
- Actor: `add()` - always succeeds if queue has space
- Thread: `offer()` with timeout + handler for backpressure

---

## 5. Code Style and Patterns

### 5.1 State Access

#### Actor Implementation
```java
void handleMessage(ActorMessage msg) {
    // No synchronization needed - actor thread only
    if (msg instanceof ActorMessage.GetUniqueId r) {
        nextId++;  // Safe - only accessed by actor thread
        r.respondTo().complete(nextId);
    }
}
```

**Style:** Implicit thread safety through single-threaded execution

#### Thread Implementation
```java
@Override
public void onNext(ActorMessage msg) {
    long stamp = lock.writeLock();
    try {
        if (msg.type == ActorMessage.Type.GET_UNIQUE_ID) {
            nextId++;
            msg.respondTo.complete(nextId);
        }
    } finally {
        lock.unlockWrite(stamp);
    }
}
```

**Style:** Explicit locking with StampedLock for potential multi-subscriber scenarios

### 5.2 Message Handling

#### Actor Implementation: Pattern Matching
```java
if (msg instanceof ActorMessage.GetUniqueId r) {
    nextId++;
    r.respondTo().complete(nextId);
} else if (msg instanceof ActorMessage.Increment r) {
    value++;
    r.respondTo().complete(value);
}
// ... more cases
```

**Style:** Type-based dispatch with record pattern matching

#### Thread Implementation: Enum Switch
```java
if (msg.type == ActorMessage.Type.GET_UNIQUE_ID) {
    nextId++;
    msg.respondTo.complete(nextId);
} else if (msg.type == ActorMessage.Type.INCREMENT) {
    value++;
    msg.respondTo.complete(value);
}
// ... more cases
```

**Style:** Value-based dispatch with enum comparison

---

## 6. Thread Safety and Concurrency

### 6.1 Actor Implementation

**Thread Safety Model:**
- Single-threaded actor guarantees no race conditions
- No locks needed inside actor
- BlockingQueue is thread-safe internally

**Concurrency Guarantees:**
- Messages processed one at a time
- No interleaving of message handling
- Predictable execution order

### 6.2 Thread Implementation

**Thread Safety Model:**
- StampedLock protects actor state
- Write lock for message handling
- Optimistic read support available

**Concurrency Guarantees:**
- Flow.Subscriber is NOT thread-safe by default
- Lock required for shared state
- Subscription callbacks sequential per subscriber

---

## 7. Backpressure and Flow Control

### 7.1 Actor Implementation

**Backpressure Mechanism:**
```java
// Producer side - blocks if queue full
sender.put(message);  // Blocks
```

```java
// Alternative - fails if queue full
sender.add(message);  // throws IllegalStateException if full
```

**Control:** Manual blocking or exception handling

### 7.2 Thread Implementation

**Backpressure Mechanism:**
```java
publisher.offer(message, 1, TimeUnit.MILLISECONDS, (p, m) -> {
    // This handler is called when buffer is full
    System.out.println("Backpressure applied!");
    return false;  // false = message rejected
});
```

**Control:** Built-in via offer() handler + request()

**Flow Control:**
```java
// Slow down message processing
subscription.request(1);  // Only request one at a time

// Or speed up
subscription.request(100);  // Process up to 100 at once

// Pause entirely
subscription.cancel();  // Stop receiving messages
```

---

## 8. Error Handling and Recovery

### 8.1 Actor Implementation

**Error Detection:**
```java
while (true) {
    try {
        ActorMessage msg = receiver.take();
        handleMessage(msg);
    } catch (InterruptedException e) {
        // Graceful shutdown
        break;
    }
}
```

**Recovery:** Limited—primarily thread interruption

### 8.2 Thread Implementation

**Error Handling:**
```java
@Override
public void onError(Throwable throwable) {
    tracer.traceError("MyActor-" + instanceId, "Error", new Exception(throwable.toString()));
}

@Override
public void onComplete() {
    tracer.traceLifecycle("MyActor-" + instanceId, "Completed");
}
```

**Recovery:** Can subscribe again after error, or implement retry logic in onError

---

## 9. Performance Characteristics

### 9.1 Memory Usage

| Aspect | Actor | Thread |
|--------|-------|--------|
| Buffer | LinkedBlockingQueue (fixed) | SubmissionPublisher (dynamic) |
| Object overhead | One message object per send | Similar |
| Lock contention | None (single thread) | StampedLock (minimal) |

### 9.2 Latency

| Aspect | Actor | Thread |
|--------|-------|--------|
| Message delivery | Consistent (blocking take) | Variable (push-based) |
| First message | After take() returns | After request() + push |
| Backpressure | Blocks producer | Calls handler + returns |

### 9.3 Throughput

| Aspect | Actor | Thread |
|--------|-------|--------|
| Maximum | High (queue bounded) | High (buffer sized) |
| Burst handling | Queue fills, then blocks | offer() returns quickly |

---

## 10. When to Use Each

### Use Actor Implementation When:

1. **Simplicity is priority** - Easier to understand and debug
2. **Fixed workload** - Known, predictable message rates
3. **Learning actor patterns** - Educational scenarios
4. **Single consumer per channel** - Simple producer-consumer
5. **Blocking is acceptable** - Traditional async patterns

### Use Thread Implementation When:

1. **Backpressure is critical** - System may receive bursts
2. **Reactive architecture** - Building reactive microservices
3. **Multiple subscribers** - One publisher, many actors
4. **Flow control needed** - Need to pause/resume/cancel
5. **Standardized patterns** - Working with reactive streams

---

## 11. Summary and Recommendations

### Summary Table

| Aspect | Actor (BlockingQueue) | Thread (Flow) |
|--------|----------------------|---------------|
| **Paradigm** | Pull-based | Push-based |
| **API Style** | Simple, blocking | Reactive, callback-based |
| **Backpressure** | Manual (put vs add) | Built-in (offer + handler) |
| **State Safety** | Implicit (single thread) | Explicit (StampedLock) |
| **Flow Control** | Not available | request(), cancel() |
| **Learning Curve** | Lower | Higher |
| **Flexibility** | Moderate | Higher |

### Recommendations

**For Beginners:**
Start with the Actor Implementation (`actor-java/`) to understand fundamental actor patterns. The blocking queue model is more intuitive and mirrors how actors work in many other languages.

**For Production Systems:**
Consider the Thread Implementation (`thread-java17/`) if you need:
- Built-in backpressure handling
- Subscription control for flow management
- Integration with reactive streams ecosystem

**For Learning Both:**
Work through both implementations to understand the spectrum of concurrency approaches in Java. This knowledge is invaluable for designing robust concurrent systems.

---

## Quick Reference: Key Differences at a Glance

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          KEY DIFFERENCES                                │
├─────────────────────────┬───────────────────┬──────────────────────────┤
│                         │   Actor           │    Thread                │
│                         │ (BlockingQueue)   │    (Flow API)            │
├─────────────────────────┼───────────────────┼──────────────────────────┤
│ Receive messages        │ receiver.take()   │ onNext() callback        │
│ Send messages           │ queue.add()       │ publisher.offer()        │
│ Actor interface        │ Runnable          │ Flow.Subscriber          │
│ Backpressure            │ Manual blocking   │ Built-in handler         │
│ Flow control           │ Not available     │ request(), cancel()      │
│ State safety           │ Implicit          │ StampedLock explicit     │
│ Message types          │ Sealed interfaces │ Enum + class             │
│ Shutdown signal        │ InterruptedException│ subscription.cancel()   │
└─────────────────────────┴───────────────────┴──────────────────────────┘
```

---

## Conclusion

Both implementations are valid approaches to building actor-based systems in Java 17. The choice between them depends on your specific requirements:

- **Choose Actor (BlockingQueue)** for simplicity, learning, and straightforward use cases
- **Choose Thread (Flow)** for production systems requiring backpressure, reactive patterns, and flow control

Understanding both approaches makes you a better concurrent software engineer. The principles learned here apply to many other concurrency frameworks and languages.

Happy coding!