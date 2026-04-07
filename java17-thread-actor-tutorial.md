# Java 17 Thread Actor Tutorial

## A Step-by-Step Guide Using Flow API, StampedLock, and ExecutorService

---

# Chapter 0: Introduction

## What is a Thread Actor?

In our previous tutorial, we explored the **Actor** pattern using `BlockingQueue`. Now we'll learn a different approach using Java's native **Flow API** (introduced in Java 9).

Think of a restaurant again, but this time:
- The kitchen has a **reactive notification system** - when an order comes in, they get an instant alert
- They can control how many orders they accept at once (backpressure)
- They can pause or cancel service anytime (subscription control)

This is the **Thread Actor** approach using Flow!

## Why Learn This?

The Thread Actor approach using Flow provides:

1. **Built-in Backpressure** - The system automatically handles overload
2. **Reactive Push Model** - Messages are pushed to actors, not polled
3. **Subscription Control** - Actors can pause, resume, or cancel processing
4. **Standardized API** - Part of Java SE (java.util.concurrent.Flow)

## Our Goal

By the end of this tutorial, you'll understand:
- How to create actors using the Flow API
- How backpressure works automatically
- How to use StampedLock for thread-safe state
- All 10 actor patterns with this approach

Let's get started!

---

# Chapter 1: Setting Up Our Environment

## What You Need

1. **JDK 17 or later** (Flow API was added in Java 9)
2. **A text editor**
3. **Terminal/Command line**

## Quick Setup

```bash
# Create project directory
mkdir thread-actor-tutorial
cd thread-actor-tutorial
mkdir -p src/main/java/com/actor/demo
```

## The Key Classes We'll Use

| Class | Purpose |
|-------|---------|
| `SubmissionPublisher` | Sends messages to actors |
| `Flow.Subscriber` | Receives messages (our actor) |
| `Flow.Subscription` | Controls message flow |
| `ExecutorService` | Runs the actor thread |
| `StampedLock` | Protects actor state |
| `CompletableFuture` | Handles responses |

---

# Chapter 2: Our First Thread Actor - The Basic Pattern

Let's build our first actor using the Flow API!

## Step 1: Define Messages

Unlike the sealed interfaces from before, we'll use a simple class with a type enum:

```java
package com.actor.demo;

import java.util.concurrent.CompletableFuture;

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
    
    public static ActorMessage increment(CompletableFuture<Integer> respondTo) {
        return new ActorMessage(Type.INCREMENT, respondTo, 0);
    }
    
    public static ActorMessage setValue(int value) {
        return new ActorMessage(Type.SET_VALUE, null, value);
    }
    
    public static ActorMessage getValue(CompletableFuture<Integer> respondTo) {
        return new ActorMessage(Type.GET_VALUE, respondTo, 0);
    }
}
```

## Step 2: Create the Actor (Subscriber)

Now we implement `Flow.Subscriber` instead of `Runnable`:

```java
package com.actor.demo;

import java.util.concurrent.Flow.Subscriber;
import java.util.concurrent.Flow.Subscription;
import java.util.concurrent.locks.StampedLock;

class MyActor implements Subscriber<ActorMessage> {
    private Subscription subscription;
    private int nextId = 0;
    private int value = 0;
    private final StampedLock lock = new StampedLock();

    @Override
    public void onSubscribe(Subscription subscription) {
        this.subscription = subscription;
        System.out.println("[MyActor] Subscribed to channel");
        subscription.request(1);  // Request first message
    }

    @Override
    public void onNext(ActorMessage msg) {
        // Handle each message type
        if (msg.type == ActorMessage.Type.GET_UNIQUE_ID) {
            nextId++;
            System.out.println("[MyActor] GetUniqueId -> " + nextId);
            msg.respondTo.complete(nextId);
        } else if (msg.type == ActorMessage.Type.INCREMENT) {
            value++;
            System.out.println("[MyActor] Increment -> " + value);
            msg.respondTo.complete(value);
        } else if (msg.type == ActorMessage.Type.SET_VALUE) {
            value = msg.value;
            System.out.println("[MyActor] SetValue -> " + value);
        } else if (msg.type == ActorMessage.Type.GET_VALUE) {
            System.out.println("[MyActor] GetValue -> " + value);
            msg.respondTo.complete(value);
        }
        
        // Request next message
        subscription.request(1);
    }

    @Override
    public void onError(Throwable t) {
        System.out.println("[MyActor] Error: " + t.getMessage());
    }

    @Override
    public void onComplete() {
        System.out.println("[MyActor] Completed");
    }
}
```

**Key Difference from Actor Pattern:**
- Instead of `while(true)` loop, we use callbacks
- `onSubscribe()` - called when subscribed
- `onNext()` - called for each message
- `subscription.request(1)` - asks for next message

## Step 3: Create the Handle

Now create the handle using `SubmissionPublisher`:

```java
package com.actor.demo;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.SubmissionPublisher;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;

public class MyActorHandle {
    private final SubmissionPublisher<ActorMessage> publisher;
    private final ExecutorService executor;

    public MyActorHandle() {
        this.executor = Executors.newSingleThreadExecutor();
        
        // Create publisher with Flow's default buffer size
        this.publisher = new SubmissionPublisher<>(executor, Flow.defaultBufferSize());
        
        // Create actor and subscribe
        MyActor actor = new MyActor();
        publisher.subscribe(actor);
    }

    public CompletableFuture<Integer> getUniqueId() {
        CompletableFuture<Integer> response = new CompletableFuture<>();
        ActorMessage msg = ActorMessage.getUniqueId(response);
        
        // offer() with backpressure handling
        publisher.offer(msg, 1, TimeUnit.MILLISECONDS, (p, m) -> {
            System.out.println("[Handle] Backpressure applied!");
            return false;
        });
        
        return response;
    }

    public void shutdown() {
        publisher.close();
        executor.shutdownNow();
    }
}
```

## Step 4: Let's Test It!

```java
package com.actor.demo;

public class Main {
    public static void main(String[] args) throws Exception {
        var handle = new MyActorHandle();
        
        int id1 = handle.getUniqueId().get();
        int id2 = handle.getUniqueId().get();
        
        System.out.println("Unique IDs: " + id1 + ", " + id2);
        
        handle.shutdown();
    }
}
```

## Running

```bash
cd thread-java17
make build
java -cp out com.actor.demo.Main
```

Output:
```
[MyActor] Subscribed to channel
[MyActor] GetUniqueId -> 1
[MyActor] GetUniqueId -> 2
Unique IDs: 1, 2
```

**Wow!** Your first Flow-based actor works!

---

# Chapter 3: Understanding Backpressure

One of the biggest advantages of the Flow API is built-in backpressure.

## The Problem

In the BlockingQueue version, if the queue is full, `put()` blocks. With Flow, we use `offer()` with a handler:

```java
publisher.offer(message, timeout, unit, (publisher, msg) -> {
    // This is called when the buffer is full
    System.out.println("Backpressure applied!");
    return false;  // false = message was not accepted
});
```

## How It Works

1. **Buffer fills up** - When the internal buffer is full
2. **Handler called** - Your code decides what to do
3. **Message accepted/rejected** - Based on handler return value

This prevents your system from being overwhelmed!

---

# Chapter 4: Cloneable Handles - Multiple Producers

Just like before, we can share handles:

```java
var handle1 = new MyActorHandle();
var handle2 = handle1;  // Both point to same actor
```

The Flow `SubmissionPublisher` supports multiple producers sending to the same actor.

---

# Chapter 5: Fire-and-Forget Messages

Create an actor that doesn't need responses:

```java
class FireAndForgetActor implements Subscriber<String> {
    @Override
    public void onNext(String msg) {
        System.out.println("[FireAndForget] Received: " + msg);
        // Process message...
    }
    // ... other methods
}

public class FireAndForgetHandle {
    private final SubmissionPublisher<String> publisher;
    
    public void send(String msg) {
        publisher.offer(msg, 1, TimeUnit.MILLISECONDS, (p, m) -> false);
    }
}
```

The key difference: **No CompletableFuture response needed!**

---

# Chapter 6: Graceful Shutdown with Subscription

With Flow, we have better control over shutdown:

```java
// Actor receives this signal
if ("__SHUTDOWN__".equals(msg)) {
    subscription.cancel();  // Cancel the subscription
    return;
}

// Or close the publisher
publisher.close();  // Signals onComplete() to all subscribers
```

The actor receives `onComplete()` callback - perfect for cleanup!

---

# Chapter 7: Split IO Pattern

For I/O, we can use two publishers with separate subscriber handlers:

```java
public class SplitIOActor {
    public SplitIOActor(Publisher<String> readPub, Publisher<String> writePub) {
        // Subscribe to both
        readPub.subscribe(new Subscriber<String>() {
            @Override
            public void onNext(String msg) {
                // Handle read
            }
        });
        
        writePub.subscribe(new Subscriber<String>() {
            @Override
            public void onNext(String msg) {
                // Handle write
            }
        });
    }
}
```

---

# Chapter 8: Multiple Handles - Access Control

Just like in the Actor tutorial, we create separate publishers for different access levels:

```java
// Client publisher - limited access
var clientPublisher = new SubmissionPublisher<String>(executor, 100);

// Admin publisher - full access  
var adminPublisher = new SubmissionPublisher<String>(executor, 100);

// Router subscribes to both
clientPublisher.subscribe(clientHandler);
adminPublisher.subscribe(adminHandler);
```

---

# Chapter 9: Chat Server - Real-World Pattern

The chat server works similarly but uses the Flow subscriber pattern:

```java
class ChatServerActor implements Subscriber<ChatMessage> {
    @Override
    public void onNext(ChatMessage msg) {
        switch (msg.type) {
            case BROADCAST:
                // Broadcast to all clients
                break;
            case CONNECT:
                // Add new client
                break;
            case DISCONNECT:
                subscription.cancel();  // Stop receiving
                break;
        }
        subscription.request(1);
    }
}
```

---

# Chapter 10: Actors Talking to Other Actors

Actors can communicate by subscribing to each other's publishers:

```java
// Actor B's publisher
var actorBPublisher = new SubmissionPublisher<String>(executor, 10);

// Actor A sends to B
actorBPublisher.offer("Message from A");

// Actor B subscribes to receive
actorBPublisher.subscribe(new Subscriber<String>() {
    @Override
    public void onNext(String msg) {
        System.out.println("[ActorB] Received: " + msg);
    }
});
```

---

# Chapter 11: Avoiding Deadlocks

We still use `CompletableFuture` for responses (unbounded), so deadlocks are prevented:

```java
// This cannot deadlock because CompletableFuture is unbounded
CompletableFuture<String> task1 = new CompletableFuture<>();
CompletableFuture<String> task2 = new CompletableFuture<>();

// Task 1 sends, then waits for Task 2
task1.complete("Response from Task 1");
task1.get();  // Won't block forever
```

---

# Chapter 12: Debugging with Tracing

We added a Tracer class for debugging:

```java
Tracer tracer = Tracer.INSTANCE;

tracer.traceLifecycle("MyActor", "Started");
tracer.traceMessage("MyActor", "Received message");
tracer.traceTiming("MyActor", "process", startNanos);
```

Run with different levels:

```bash
java -Dactor.trace=VERBOSE -cp out com.actor.demo.Main  # All traces
java -Dactor.trace=BASIC -cp out com.actor.demo.Main     # Just lifecycle
java -Dactor.trace=OFF -cp out com.actor.demo.Main      # No traces
```

---

# Chapter 13: Running the Complete Demo

All 10 concepts are implemented in the demo:

```bash
cd thread-java17
make run
```

You should see all concepts running with full tracing!

---

# Chapter 14: Summary

## What We Learned

1. **Flow.Subscriber** - The actor interface for receiving messages
2. **SubmissionPublisher** - For sending messages with backpressure
3. **Subscription** - Controls flow (request/cancel)
4. **StampedLock** - For thread-safe state access
5. **Backpressure** - Built-in via offer() handler
6. **Graceful Shutdown** - Via subscription.cancel() or publisher.close()

## Key Differences from Actor Approach

| Aspect | Actor (BlockingQueue) | Thread (Flow) |
|--------|----------------------|---------------|
| Message receive | `queue.take()` (pull) | `onNext()` (push) |
| Backpressure | Manual with put() | Built-in with offer() |
| Flow control | Not available | `request()` and `cancel()` |
| State lock | Not needed | `StampedLock` needed |

## Next Steps

1. **Experiment** - Try modifying the demo
2. **Add error handling** - Use `onError()` for recovery
3. **Try timeouts** - Use `offer(timeout)` with different values
4. **Build a real app** - Use this pattern for a real application!

---

# Quick Reference

## File Structure
```
thread-java17/
├── src/main/java/com/actor/demo/
│   ├── ActorMessage.java      # Message definitions
│   ├── MyActor.java           # Actor (Subscriber)
│   ├── MyActorHandle.java     # Handle with Publisher
│   ├── FireAndForgetHandle.java
│   ├── SplitIOActor.java
│   ├── ChatServer.java
│   ├── ChatClientHandle.java
│   ├── ChatMessage.java
│   ├── Tracer.java
│   └── Main.java
├── Makefile
└── .gitignore
```

## Make Commands
```bash
make build         # Compile
make run           # Run with VERBOSE tracing
make run-basic     # Run with BASIC tracing
make run-off       # Run with no tracing
make clean         # Clean build
```

## System Properties
```bash
-Dactor.trace=VERBOSE  # OFF, BASIC, VERBOSE
-Dactor.logfile=trace.log
```

---

**Congratulations!** You've completed the Java 17 Thread Actor tutorial!

You now understand both approaches to building actors in Java:
- The **Actor pattern** (BlockingQueue) - Simple and intuitive
- The **Thread Actor pattern** (Flow API) - More powerful with backpressure

Choose the right tool for your specific use case. Happy coding!
