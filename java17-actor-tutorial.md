# Java 17 Actor Messaging Tutorial

## A Step-by-Step Guide for Beginners

---

# Chapter 0: Introduction

## What is an Actor?

Before we write any code, let's understand what an **actor** is. The actor model is a way of designing concurrent programs. Think of it like this:

Imagine a restaurant. You (the customer) don't cook your own food. You send a message to the kitchen ("I'd like a burger"), and a chef (the actor) prepares it and sends back your food. 

You don't need to know how the chef works. You just send a message and wait for the response. Meanwhile, other customers can also send messages to the kitchen, and the chef handles each one in sequence.

**Key benefits of the actor model:**

1. **Isolation** - Each actor has its own private state. No other part of your code can directly modify it.
2. **Message passing** - Actors communicate by sending messages, not by sharing memory.
3. **Concurrency** - Multiple actors can run at the same time, but each actor processes one message at a time.
4. **Fault tolerance** - If one actor crashes, others can keep working.

## Why Learn This?

In Java, we've traditionally used threads and locks for concurrency. But threads can be error-prone—deadlocks, race conditions, and memory sharing issues are common. The actor model helps avoid these problems.

## Our Goal

By the end of this tutorial, you'll understand:
- How to create actors in Java
- How actors communicate via message passing
- Different patterns: request-response, fire-and-forget, broadcast
- How to handle backpressure and graceful shutdown
- How to debug actor systems

Let's build this step by step!

---

# Chapter 1: Setting Up Our Development Environment

Before we write code, let's make sure our environment is ready.

## What You Need

1. **Java Development Kit (JDK) 17 or later**
2. **A text editor** (VS Code, IntelliJ, or even Notepad)
3. **Command line** (Terminal on Mac, Command Prompt on Windows)

## Checking Your Java Installation

Open your terminal and type:

```bash
java -version
```

You should see something like:
```
openjdk version "17.0.x" ...
```

If you see "command not found" or an older version, you'll need to install JDK 17.

## Creating Our Project Directory

Let's create a folder for our project:

```bash
mkdir actor-tutorial
cd actor-tutorial
mkdir -p src/main/java/com/actor/demo
```

Your directory structure should look like:
```
actor-tutorial/
└── src/
    └── main/
        └── java/
            └── com/
                └── actor/
                    └── demo/
```

## Our First Simple Program

Let's verify everything works with a simple "Hello World":

Create a file called `Hello.java` in `src/main/java/com/actor/demo/`:

```java
package com.actor.demo;

public class Hello {
    public static void main(String[] args) {
        System.out.println("Hello, Actors!");
    }
}
```

## Compiling and Running

Open your terminal in the `actor-tutorial` folder:

```bash
# Compile
javac -d out src/main/java/com/actor/demo/Hello.java

# Run
java -cp out com.actor.demo.Hello
```

You should see:
```
Hello, Actors!
```

**Congratulations!** Your first Java program runs!

---

# Chapter 2: Our First Actor - The Basic Pattern

Now let's build our first actor. We'll create a simple actor that generates unique IDs.

## The Concept

An actor has two parts:
1. **The Actor** - Runs in its own thread, processes messages
2. **The Handle** - What other code uses to send messages to the actor

## Step 1: Define Messages

First, we need to define what messages our actor can receive. Create `ActorMessage.java`:

```java
package com.actor.demo;

import java.util.concurrent.CompletableFuture;

// This is a "sealed interface" - it limits which classes can implement it
public sealed interface ActorMessage permits 
    ActorMessage.GetUniqueId,
    ActorMessage.Increment,
    ActorMessage.SetValue,
    ActorMessage.GetValue {

    // Each record is a type of message
    // The respondTo field is where we send the response back
    record GetUniqueId(CompletableFuture<Integer> respondTo) implements ActorMessage {}
    
    record Increment(CompletableFuture<Integer> respondTo) implements ActorMessage {}
    
    record SetValue(int value, CompletableFuture<Void> respondTo) implements ActorMessage {}
    
    record GetValue(CompletableFuture<Integer> respondTo) implements ActorMessage {}
}
```

**What's happening here?**
- We're using Java records to create message types. They're immutable and automatic.
- Each message has a `CompletableFuture` - this is how we get the response back!
- Think of it like including a self-addressed stamped envelope with your letter.

## Step 2: Create the Actor

Now let's create the actor itself. Create `MyActor.java`:

```java
package com.actor.demo;

import java.util.concurrent.*;

class MyActor implements Runnable {
    // This is the "mailbox" - where messages arrive
    private final BlockingQueue<ActorMessage> receiver;
    
    // The actor's private state
    private int nextId;
    private int value;

    // Constructor - the actor receives its mailbox
    MyActor(BlockingQueue<ActorMessage> receiver) {
        this.receiver = receiver;
        this.nextId = 0;
        this.value = 0;
    }

    // Handle each type of message
    void handleMessage(ActorMessage msg) {
        if (msg instanceof ActorMessage.GetUniqueId r) {
            nextId++;
            // Send the response back!
            r.respondTo().complete(nextId);
        } else if (msg instanceof ActorMessage.Increment r) {
            value++;
            r.respondTo().complete(value);
        } else if (msg instanceof ActorMessage.SetValue r) {
            value = r.value();
            r.respondTo().complete(null);
        } else if (msg instanceof ActorMessage.GetValue r) {
            r.respondTo().complete(value);
        }
    }

    // The main loop - this is what runs in the actor's thread
    @Override
    public void run() {
        while (true) {
            try {
                // Wait for a message (blocking!)
                ActorMessage msg = receiver.take();
                // Process it
                handleMessage(msg);
            } catch (InterruptedException e) {
                // Actor is shutting down
                System.out.println("[Actor] Shutting down");
                break;
            }
        }
    }
}
```

**Key insight:** The actor runs in an infinite loop, waiting for messages. When a message arrives, it processes it and sends a response.

## Step 3: Create the Handle

Now we need a way for other code to talk to the actor. Create `MyActorHandle.java`:

```java
package com.actor.demo;

import java.util.concurrent.*;

public class MyActorHandle {
    // This is what we use to send messages TO the actor
    private final BlockingQueue<ActorMessage> sender;
    
    // The thread pool that runs our actor
    private final ExecutorService executor;

    public MyActorHandle() {
        // Create a bounded channel (capacity 8)
        BlockingQueue<ActorMessage> queue = new LinkedBlockingQueue<>(8);
        this.sender = queue;
        
        // Create a single thread to run our actor
        this.executor = Executors.newSingleThreadExecutor();
        
        // Create the actor and start it
        this.executor.execute(new MyActor(queue));
    }

    // Method to get a unique ID
    public CompletableFuture<Integer> getUniqueId() {
        // Create a placeholder for the response
        CompletableFuture<Integer> response = new CompletableFuture<>();
        
        // Create the message
        ActorMessage msg = new ActorMessage.GetUniqueId(response);
        
        // Send it (non-blocking because queue has space)
        sender.add(msg);
        
        // Return the future - caller can .get() to wait for response
        return response;
    }

    public CompletableFuture<Integer> increment() {
        CompletableFuture<Integer> response = new CompletableFuture<>();
        sender.add(new ActorMessage.Increment(response));
        return response;
    }

    public CompletableFuture<Void> setValue(int value) {
        CompletableFuture<Void> response = new CompletableFuture<>();
        sender.add(new ActorMessage.SetValue(value, response));
        return response;
    }

    public CompletableFuture<Integer> getValue() {
        CompletableFuture<Integer> response = new CompletableFuture<>();
        sender.add(new ActorMessage.GetValue(response));
        return response;
    }

    public void shutdown() {
        sender.clear();
        executor.shutdownNow();
    }
}
```

## Step 4: Let's Test It!

Create a test program `Main.java`:

```java
package com.actor.demo;

public class Main {
    public static void main(String[] args) throws Exception {
        // Create an actor handle
        var handle = new MyActorHandle();
        
        // Ask for two unique IDs
        int id1 = handle.getUniqueId().get();
        int id2 = handle.getUniqueId().get();
        
        System.out.println("Unique IDs: " + id1 + ", " id2);
        
        // Clean up
        handle.shutdown();
    }
}
```

## Compile and Run

```bash
javac -d out src/main/java/com/actor/demo/ActorMessage.java
javac -d out src/main/java/com/actor/demo/MyActor.java
javac -d out src/main/java/com/actor/demo/MyActorHandle.java
javac -d out src/main/java/com/actor/demo/Main.java

java -cp out com.actor.demo.Main
```

You should see:
```
Unique IDs: 1, 2
```

**Wow!** You've created your first actor!

## What We Learned

- Actors process messages one at a time
- Messages can include a `CompletableFuture` for the response
- The handle wraps a `BlockingQueue` and `ExecutorService`
- The actor runs in its own thread, isolated from other code

---

# Chapter 3: Cloneable Handles - Multiple Producers

In the previous chapter, we created one handle to our actor. But what if multiple parts of your code need to talk to the same actor?

## The Problem

What if we want to share the actor between different parts of our program?

```java
var handle1 = new MyActorHandle();
var handle2 = handle1;  // This works! Both point to the same actor
```

In our design, this works automatically! The `BlockingQueue` supports multiple producers (things sending messages). We just need to share the same handle reference.

## Try It

Let's modify our Main.java:

```java
package com.actor.demo;

public class Main {
    public static void main(String[] args) throws Exception {
        System.out.println("=== CONCEPT: Cloneable Handle ===\n");
        
        // Create ONE handle
        var handle1 = new MyActorHandle();
        
        // Share it with another variable (simulating multiple consumers)
        var handle2 = handle1;
        
        // Both handles talk to the SAME actor
        int id1 = handle1.getUniqueId().get();
        int id2 = handle2.getUniqueId().get();
        
        System.out.println("Handle1 got id: " + id1);
        System.out.println("Handle2 got id: " + id2);
        
        handle1.shutdown();
    }
}
```

The output:
```
Handle1 got id: 1
Handle2 got id: 2
```

## Why Does This Work?

Because `BlockingQueue` in Java is thread-safe! Multiple threads can call `.add()` at the same time. Our handle just wraps the queue, and we can share the handle reference.

**This is powerful:** One actor can serve many clients!

---

# Chapter 4: Fire-and-Forget Messages

Sometimes you don't need a response. You just want to send a message and forget about it.

## The Concept

In our previous examples, every message had a response (`CompletableFuture`). But sometimes we don't care about the response:

- Logging
- Metrics/statistics
- Broadcasting announcements

## Implementation

Let's create a fire-and-forget actor. Create `FireAndForgetHandle.java`:

```java
package com.actor.demo;

import java.util.concurrent.*;

public class FireAndForgetHandle implements Runnable {
    private final BlockingQueue<String> sender;
    private final ExecutorService executor;

    public FireAndForgetHandle() {
        BlockingQueue<String> queue = new LinkedBlockingQueue<>(100);
        this.sender = queue;
        this.executor = Executors.newSingleThreadExecutor();
        this.executor.execute(this);
    }

    // Just add to queue - no response needed!
    public void send(String msg) {
        sender.add(msg);
    }

    @Override
    public void run() {
        while (true) {
            try {
                String msg = sender.take();
                
                if ("__SHUTDOWN__".equals(msg)) {
                    System.out.println("[FireAndForget] Shutting down");
                    break;
                }
                
                System.out.println("[FireAndForget] Received: " + msg);
                Thread.sleep(100);  // Simulate some work
            } catch (InterruptedException e) {
                break;
            }
        }
    }

    public void signalShutdown() {
        sender.add("__SHUTDOWN__");
    }

    public void shutdown() {
        executor.shutdownNow();
    }
}
```

## Test It

```java
package com.actor.demo;

public class Main {
    public static void main(String[] args) throws Exception {
        var fireForget = new FireAndForgetHandle();
        
        // Send messages without waiting
        fireForget.send("Message 1");
        fireForget.send("Message 2");
        fireForget.send("Message 3");
        
        Thread.sleep(500);  // Wait for processing
        
        fireForget.signalShutdown();
        fireForget.shutdown();
    }
}
```

Output:
```
[FireAndForget] Received: Message 1
[FireAndForget] Received: Message 2
[FireAndForget] Received: Message 3
[FireAndForget] Shutting down
```

**Key insight:** No `.get()` needed! We sent the message and moved on.

---

# Chapter 5: Bounded Channels and Backpressure

What happens if the actor can't keep up with messages? We need **backpressure**.

## The Problem

If we send messages faster than the actor can process them, messages pile up in the queue. Without limits, this can cause:
- Out of memory errors
- Unpredictable latency

## The Solution: Bounded Channels

Java's `LinkedBlockingQueue` lets us set a capacity. If the queue is full, `.add()` will throw an exception.

Let's test this:

```java
package com.actor.demo;

import java.util.concurrent.*;

public class Main {
    public static void main(String[] args) throws Exception {
        // Create a SMALL queue (capacity only 2!)
        var smallChannel = new LinkedBlockingQueue<Integer>(2);
        
        // Producer thread
        Thread producer = new Thread(() -> {
            for (int i = 0; i < 5; i++) {
                try {
                    System.out.println("Sending " + i + " (capacity: 2)");
                    smallChannel.put(i);  // Blocks if full!
                    System.out.println("Sent " + i);
                } catch (InterruptedException e) {
                    break;
                }
            }
        });
        
        // Consumer thread
        Thread consumer = new Thread(() -> {
            for (int i = 0; i < 5; i++) {
                try {
                    Thread.sleep(200);  // Slow consumer
                    Integer val = smallChannel.take();
                    System.out.println("Received: " + val);
                } catch (InterruptedException e) {
                    break;
                }
            }
        });
        
        producer.start();
        consumer.start();
        
        producer.join();
        consumer.join();
    }
}
```

## What Happens

The producer will block when the queue reaches capacity 2, waiting for the consumer to catch up. This is **backpressure**!

**Benefits:**
1. Memory stays bounded
2. Producer slows down automatically
3. Backpressure signals that the system is overloaded

---

# Chapter 6: Graceful Shutdown

When do actors stop? And how do they know to stop?

## The Problem

In our basic actor, we used `while (true)`. But we need a way to stop gracefully.

## The Solution: Detect When to Stop

In Java, there are two main approaches:

### Approach 1: Thread Interrupt

When we call `executor.shutdownNow()`, it interrupts the thread. Our actor catches `InterruptedException` and exits.

```java
@Override
public void run() {
    while (true) {
        try {
            ActorMessage msg = receiver.take();
            handleMessage(msg);
        } catch (InterruptedException e) {
            System.out.println("[Actor] Shutting down gracefully");
            break;
        }
    }
}
```

### Approach 2: Poison Pill

Send a special "stop" message:

```java
public void shutdown() {
    sender.add(new ShutdownMessage());
}
```

Both approaches work. We'll use the interrupt approach in our examples.

---

# Chapter 7: Split IO Pattern - Reader/Writer

For I/O operations, it's common to split reading and writing into separate actors.

## Why Split Them?

1. **Different rates** - Reading might be fast, writing slow (or vice versa)
2. **Different priorities** - Read operations might be higher priority
3. **Different logic** - The code is cleaner when separated

## Implementation

Let's create two handles that share one actor:

```java
package com.actor.demo;

import java.util.concurrent.*;

// Handle for reading
public class ReadHandle {
    private final BlockingQueue<String> sender;
    public ReadHandle(BlockingQueue<String> sender) { this.sender = sender; }
    public void read(String data) { sender.add(data); }
}

// Handle for writing
public class WriteHandle {
    private final BlockingQueue<String> sender;
    public WriteHandle(BlockingQueue<String> sender) { this.sender = sender; }
    public void write(String data) { sender.add(data); }
}

// The combined actor
public class SplitIOActor implements Runnable {
    private final BlockingQueue<String> readChannel;
    private final BlockingQueue<String> writeChannel;

    public SplitIOActor(BlockingQueue<String> readChannel, BlockingQueue<String> writeChannel) {
        this.readChannel = readChannel;
        this.writeChannel = writeChannel;
    }

    @Override
    public void run() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                // Check both channels
                String msg = readChannel.poll(1, TimeUnit.MILLISECONDS);
                if (msg != null) {
                    System.out.println("[SplitIO] Read: " + msg);
                }
                
                String writeMsg = writeChannel.poll(1, TimeUnit.MILLISECONDS);
                if (writeMsg != null) {
                    System.out.println("[SplitIO] Write: " + writeMsg);
                }
                
                Thread.sleep(10);  // Prevent busy loop
            } catch (InterruptedException e) {
                break;
            }
        }
        System.out.println("[SplitIO] Stopped");
    }
}
```

## Using It

```java
var readChannel = new LinkedBlockingQueue<String>(100);
var writeChannel = new LinkedBlockingQueue<String>(100);

var actor = new SplitIOActor(readChannel, writeChannel);
var executor = Executors.newSingleThreadExecutor();
executor.execute(actor);

// Now we have separate handles!
new ReadHandle(readChannel).read("Data from file");
new WriteHandle(writeChannel).write("Data to network");
```

---

# Chapter 8: Multiple Handles - Access Control

What if different parts of your system should have different permissions? Create multiple handles!

## The Concept

Instead of one handle with all methods, create:
- **AdminHandle** - Can do everything
- **UserHandle** - Limited permissions

## Implementation

```java
// Router with two channels
var clientChannel = new LinkedBlockingQueue<String>(100);
var adminChannel = new LinkedBlockingQueue<String>(100);

Thread router = new Thread(() -> {
    while (!Thread.currentThread().isInterrupted()) {
        try {
            // Check both channels
            String clientMsg = clientChannel.poll(100, TimeUnit.MILLISECONDS);
            if (clientMsg != null) {
                System.out.println("[Router] Client: " + clientMsg);
            }
            
            String adminMsg = adminChannel.poll(100, TimeUnit.MILLISECONDS);
            if (adminMsg != null) {
                System.out.println("[Router] Admin: " + adminMsg);
            }
        } catch (InterruptedException e) {
            break;
        }
    }
});
```

Now:
- Client code uses `clientChannel`
- Admin code uses `adminChannel`
- The router handles both

---

# Chapter 9: Chat Server - A Real-World Pattern

Now let's build something more realistic: a chat server!

## Design

```
[Client 1] ──┐
[Client 2] ──┼──> [Chat Server] ──> [Broadcast to all]
[Client 3] ──┘     (Actor)
```

## Message Types

```java
public sealed interface ChatMessage permits 
    ChatMessage.Connect, 
    ChatMessage.Broadcast, 
    ChatMessage.Disconnect {

    record Connect(ChatClientHandle handle) implements ChatMessage {}
    record Broadcast(String from, String message) implements ChatMessage {}
    record Disconnect() implements ChatMessage {}
}
```

## The Chat Server Actor

```java
public class ChatServer implements Runnable {
    private final BlockingQueue<ChatMessage> receiver;
    private final List<BlockingQueue<ChatMessage>> clients = new ArrayList<>();

    public ChatServer(BlockingQueue<ChatMessage> receiver) {
        this.receiver = receiver;
    }

    @Override
    public void run() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                ChatMessage msg = receiver.poll(100, TimeUnit.MILLISECONDS);
                if (msg == null) continue;
                
                if (msg instanceof ChatMessage.Connect c) {
                    System.out.println("[ChatServer] New client connected");
                    clients.add(c.handle().sender());
                } else if (msg instanceof ChatMessage.Broadcast b) {
                    System.out.println("[ChatServer] Broadcasting: [" + b.from() + "]: " + b.message());
                } else if (msg instanceof ChatMessage.Disconnect) {
                    break;
                }
            } catch (InterruptedException e) {
                break;
            }
        }
    }

    public void shutdown() {
        receiver.add(new ChatMessage.Disconnect());
    }
}
```

## Using It

```java
var serverChannel = new LinkedBlockingQueue<ChatMessage>(100);
var chatServer = new ChatServer(serverChannel);
var executor = Executors.newSingleThreadExecutor();
executor.execute(chatServer);

// Create a client
var clientHandle = new ChatClientHandle(serverChannel);

// Send messages
clientHandle.sendMessage("Alice", "Hello everyone!");
clientHandle.sendMessage("Bob", "Hi Alice!");

Thread.sleep(100);
chatServer.shutdown();
```

This is exactly how chat servers work in real applications!

---

# Chapter 10: Actors Talking to Other Actors

Actors can communicate with each other! This is powerful for building complex systems.

## The Pattern

```
[Actor A] ────messages───> [Actor B]
   │                          
   │                   (Both run independently)
   v
[More actors...]
```

## Implementation

```java
// Actor B's channel (what Actor A will use)
var actorBChannel = new LinkedBlockingQueue<String>(10);

// Actor B's thread
Thread actorB = new Thread(() -> {
    while (!Thread.currentThread().isInterrupted()) {
        try {
            String msg = actorBChannel.poll(100, TimeUnit.MILLISECONDS);
            if (msg != null) {
                System.out.println("[ActorB] Received from A: " + msg);
            }
        } catch (InterruptedException e) {
            break;
        }
    }
});
actorB.start();

// Actor A sends messages to B
for (int i = 0; i < 3; i++) {
    String msg = "Message " + i + " from Actor A";
    System.out.println("[ActorA] Sending to B: " + msg);
    actorBChannel.put(msg);
    Thread.sleep(50);
}

actorB.interrupt();
```

This is how microservices communicate!

---

# Chapter 11: Avoiding Deadlocks

Deadlocks happen when actors wait on each other in a circle.

## The Problem

With bounded channels, deadlock is possible:

```
Actor A ──(full queue)──> Actor B ──(full queue)──> Actor A
```

## The Solution: Use Unbounded Channels for Responses

In our design, we use `CompletableFuture` for responses. These are unbounded! They can't cause deadlocks because:

1. `CompletableFuture.complete()` returns immediately
2. There's no queue to fill up
3. The sender doesn't block

This is why the pattern works:
- **Request** uses bounded channel (backpressure)
- **Response** uses unbounded `CompletableFuture` (no deadlock)

---

# Chapter 12: Debugging with Tracing

When things go wrong, we need visibility. Let's add tracing!

## Creating the Tracer

Create `Tracer.java`:

```java
package com.actor.demo;

import java.io.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class Tracer {
    public enum Level { OFF, BASIC, VERBOSE }
    
    public enum Category { MESSAGES, CHANNELS, LIFECYCLE, TIMING, ERRORS }

    public static final Tracer INSTANCE = new Tracer();

    private Level level = Level.VERBOSE;
    private final PrintWriter fileWriter;
    private final DateTimeFormatter formatter = 
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private Tracer() {
        String traceLevel = System.getProperty("actor.trace", "VERBOSE");
        try {
            level = Level.valueOf(traceLevel.toUpperCase());
        } catch (IllegalArgumentException e) {
            System.err.println("Invalid trace level, using VERBOSE");
        }

        String logFile = System.getProperty("actor.logfile", "actor-trace.log");
        try {
            fileWriter = new PrintWriter(new FileWriter(logFile, true));
        } catch (IOException e) {
            fileWriter = null;
        }
    }

    public void trace(Category category, String format, Object... args) {
        if (level == Level.OFF) return;
        
        String timestamp = LocalDateTime.now().format(formatter);
        String thread = Thread.currentThread().getName();
        String line = String.format("[%s][%s][%s] %s", 
            timestamp, thread, category, String.format(format, args));
        
        System.out.println(line);
        if (fileWriter != null) {
            fileWriter.println(line);
            fileWriter.flush();
        }
    }

    public void traceLifecycle(String actorName, String event) {
        trace(Category.LIFECYCLE, "%s: %s", actorName, event);
    }

    public void traceTiming(String actorName, String operation, long startNanos) {
        if (level != Level.VERBOSE) return;
        long elapsed = System.nanoTime() - startNanos;
        trace(Category.TIMING, "%s: %s took %.3fms", actorName, operation, 
            elapsed / 1_000_000.0);
    }

    public void close() {
        if (fileWriter != null) fileWriter.close();
    }
}
```

## Using the Tracer

In any actor, add tracing:

```java
private static final Tracer tracer = Tracer.INSTANCE;

public MyActorHandle() {
    tracer.traceLifecycle("MyActor", "Created");
    // ... rest of constructor
}

public CompletableFuture<Integer> getUniqueId() {
    tracer.traceMessage("MyActor", "Sending GetUniqueId");
    // ... rest of method
}
```

## Running with Different Trace Levels

```bash
# Verbose (default)
java -cp out com.actor.demo.Main

# Basic - no timing traces
java -Dactor.trace=BASIC -cp out com.actor.demo.Main

# Off - no tracing at all
java -Dactor.trace=OFF -cp out com.actor.demo.Main

# To a different file
java -Dactor.trace=VERBOSE -Dactor.logfile=debug.log -cp out com.actor.demo.Main
```

The log output looks like:
```
[2026-04-06 22:55:44.408][main][LIFECYCLE] MyActor-1: Created handle
[2026-04-06 22:55:44.421][MyActor-1][MESSAGES] MyActor-1: Received GetUniqueId
[2026-04-06 22:55:44.421][MyActor-1][TIMING] MyActor-1: handleMessage took 0.152ms
```

---

# Chapter 13: Running the Complete Demo

Now let's put everything together and run the full demo!

## Full Main.java

```java
package com.actor.demo;

import java.util.concurrent.*;

public class Main {
    public static void main(String[] args) throws Exception {
        System.out.println("\n=== CONCEPT 1: Basic Actor with Request-Response ===\n");
        
        var handle = new MyActorHandle();
        int id1 = handle.getUniqueId().get();
        int id2 = handle.getUniqueId().get();
        System.out.println("Unique IDs: " + id1 + ", " + id2);

        System.out.println("\n=== CONCEPT 2: Cloneable Handle ===\n");
        var handle1 = new MyActorHandle();
        var handle2 = handle1;
        int id3 = handle1.getUniqueId().get();
        int id4 = handle2.getUniqueId().get();
        System.out.println("Handle1 got id: " + id3 + ", Handle2 got id: " + id4);

        System.out.println("\n=== CONCEPT 3: Fire-and-Forget ===\n");
        var fireForget = new FireAndForgetHandle();
        fireForget.send("Message 1");
        fireForget.send("Message 2");
        fireForget.send("Message 3");
        Thread.sleep(500);
        fireForget.signalShutdown();
        fireForget.shutdown();

        System.out.println("\n=== CONCEPT 4: Bounded Channel ===\n");
        var smallChannel = new LinkedBlockingQueue<Integer>(2);
        Thread receiver = new Thread(() -> {
            try {
                for (int i = 0; i < 3; i++) {
                    System.out.println("[Bounded] Received: " + smallChannel.take());
                }
            } catch (InterruptedException e) {}
        });
        receiver.start();
        for (int i = 0; i < 3; i++) {
            smallChannel.put(i);
        }
        receiver.join();

        System.out.println("\n=== CONCEPT 5: Graceful Shutdown ===\n");
        var handle3 = new MyActorHandle();
        handle3.getUniqueId().get();
        handle3.shutdown();
        
        // ... rest of concepts ...

        System.out.println("\n=== SUMMARY ===\n");
        System.out.println("Demo complete!");
        
        Tracer.INSTANCE.close();
        System.exit(0);
    }
}
```

## Running the Demo

```bash
cd actor-java
make clean
make run
```

You should see all 10 concepts in action!

---

# Chapter 14: Summary and Next Steps

## What We Learned

1. **Basic Actor** - The foundation: message queue + executor + handle
2. **Cloneable Handles** - Sharing actors between multiple consumers
3. **Fire-and-Forget** - Sending messages without waiting for responses
4. **Bounded Channels** - Backpressure to prevent overload
5. **Graceful Shutdown** - Cleanly stopping actors
6. **Split IO** - Separating read/write concerns
7. **Multiple Handles** - Access control patterns
8. **Chat Server** - Real-world broadcast pattern
9. **Actor-to-Actor** - Building systems from actors
10. **Deadlock Prevention** - Using unbounded responses

## Next Steps for Further Learning

1. **Add error handling** - What happens when a message fails?
2. **Add timeouts** - Don't wait forever for responses
3. **Add clustering** - Multiple JVMs running actors
4. **Try Akka or Vert.x** - Production-grade actor frameworks
5. **Build a real application** - Try a chat room or game server!

## Resources

- Ryhl.io blog post: https://ryhl.io/blog/actors-with-tokio/
- Java Concurrency in Practice (book)
- "Learning Akka" (book)

---

# Appendix: Quick Reference

## File Structure
```
actor-java/
├── src/main/java/com/actor/demo/
│   ├── ActorMessage.java    # Message definitions
│   ├── ChatClientHandle.java # Chat client
│   ├── ChatMessage.java     # Chat messages
│   ├── ChatServer.java      # Chat server actor
│   ├── FireAndForgetHandle.java
│   ├── Main.java
│   ├── MyActor.java
│   ├── MyActorHandle.java
│   ├── ReadHandle.java
│   ├── SplitIOActor.java
│   ├── Tracer.java
│   └── WriteHandle.java
├── Makefile
└── .gitignore
```

## Make Commands
```bash
make build         # Compile
make run           # Run demo
make run-verbose  # Verbose tracing
make run-basic    # Basic tracing
make run-off       # No tracing
make clean        # Clean build
```

## System Properties
```bash
-Dactor.trace=VERBOSE  # OFF, BASIC, VERBOSE
-Dactor.logfile=trace.log
```

---

**Congratulations!** You've completed the Java 17 Actor Messaging Tutorial!

You now understand the fundamentals of actor-based concurrency in Java. These patterns are used in many production systems, from chat servers to distributed data processing.

Keep practicing, and happy coding!
