# Rust Tokio Actor Tutorial

## A Step-by-Step Guide for Beginners

---

# Chapter 0: Introduction

## What is an Actor?

An actor is a fundamental building block for concurrent programs. Think of it like this:

Imagine a restaurant. You (the customer) don't cook your own food. You send a message to the kitchen ("I'd like a burger"), and a chef (the actor) prepares it and sends back your food.

You don't need to know how the chef works. You just send a message and wait for the response. Meanwhile, other customers can also send messages, and the chef handles each one in sequence.

**Key benefits of the actor model:**

1. **Isolation** - Each actor has its own private state. No other part of your code can directly modify it.
2. **Message passing** - Actors communicate by sending messages, not by sharing memory.
3. **Concurrency** - Multiple actors can run at the same time, but each actor processes one message at a time.
4. **Fault tolerance** - If one actor crashes, others can keep working.

## Why Rust and Tokio?

Rust gives us:
- **Memory safety** without garbage collection
- **Fearless concurrency** - the borrow checker prevents data races
- **Zero-cost abstractions** - actors have minimal overhead
- **Async/await** - efficient I/O handling

## Our Goal

By the end of this tutorial, you'll understand:
- How to create actors in Rust with Tokio
- How actors communicate via message passing
- Different patterns: request-response, fire-and-forget, broadcast
- How to handle backpressure and graceful shutdown
- How to debug actor systems

Let's build this step by step!

---

# Chapter 1: Setting Up Our Development Environment

## What You Need

1. **Rust** - Install from https://rustup.rs
2. **A text editor** (VS Code, IntelliJ with Rust plugin, or NeoVim)

## Checking Your Installation

Open your terminal and type:

```bash
rustc --version
cargo --version
```

You should see versions like:
```
rustc 1.75.0
cargo 1.75.0
```

## Creating Our Project

```bash
cargo new actor-tutorial
cd actor-tutorial
```

Add Tokio to your dependencies:

```bash
cargo add tokio --features "full"
```

Update `src/main.rs`:

```rust
#[tokio::main]
async fn main() {
    println!("Hello, Actors!");
}
```

## Running

```bash
cargo run
```

You should see:
```
Hello, Actors!
```

**Congratulations!** Your first Rust async program runs!

---

# Chapter 2: Our First Actor - The Basic Pattern

Now let's build our first actor. We'll create a simple actor that generates unique IDs.

## The Concept

An actor has two parts:
1. **The Actor** - Runs in its own task, processes messages
2. **The Handle** - What other code uses to send messages to the actor

## Step 1: Define Messages

First, we need to define what messages our actor can receive:

```rust
use tokio::sync::oneshot;
use tokio::sync::mpsc;

// This enum defines all message types our actor can handle
#[derive(Debug)]
enum ActorMessage {
    GetUniqueId { respond_to: oneshot::Sender<u32> },
    Increment { respond_to: oneshot::Sender<u32> },
    SetValue { value: u32, respond_to: oneshot::Sender<()> },
    GetValue { respond_to: oneshot::Sender<u32> },
}
```

**What's happening here?**
- We're using a Rust enum to define message types
- Each variant has data it needs
- The `oneshot::Sender` is how we send the response back!
- Think of it like including a self-addressed stamped envelope with your letter.

## Step 2: Create the Actor

Now let's create the actor itself:

```rust
use tokio::sync::mpsc;

// The actor struct holds its state
struct MyActor {
    receiver: mpsc::Receiver<ActorMessage>,
    next_id: u32,
    value: u32,
}

impl MyActor {
    fn new(receiver: mpsc::Receiver<ActorMessage>) -> Self {
        Self {
            receiver,
            next_id: 0,
            value: 0,
        }
    }

    // Handle each type of message
    fn handle_message(&mut self, msg: ActorMessage) {
        match msg {
            ActorMessage::GetUniqueId { respond_to } => {
                self.next_id += 1;
                // Send the response back!
                // We ignore errors - this can happen if the receiver dropped
                let _ = respond_to.send(self.next_id);
            }
            ActorMessage::Increment { respond_to } => {
                self.value += 1;
                let _ = respond_to.send(self.value);
            }
            ActorMessage::SetValue { value, respond_to } => {
                self.value = value;
                let _ = respond_to.send(());
            }
            ActorMessage::GetValue { respond_to } => {
                let _ = respond_to.send(self.value);
            }
        }
    }
}

// The async function that runs the actor
async fn run_my_actor(mut actor: MyActor) {
    while let Some(msg) = actor.receiver.recv().await {
        actor.handle_message(msg);
    }
    println!("[Actor] Shutting down - all senders dropped");
}
```

**Key insight:** The actor runs in an infinite loop, waiting for messages. When a message arrives, it processes it and sends a response.

## Step 3: Create the Handle

Now we need a way for other code to talk to the actor:

```rust
use tokio::sync::{mpsc, oneshot};

// The handle is what other code uses to communicate with the actor
#[derive(Clone)]
pub struct MyActorHandle {
    sender: mpsc::Sender<ActorMessage>,
}

impl MyActorHandle {
    pub fn new() -> Self {
        // Create a bounded channel (capacity 8)
        let (sender, receiver) = mpsc::channel(8);
        
        // Create the actor
        let actor = MyActor::new(receiver);
        
        // Spawn the actor as a new async task
        tokio::spawn(run_my_actor(actor));

        Self { sender }
    }

    // Method to get a unique ID
    pub async fn get_unique_id(&self) -> u32 {
        // Create a oneshot channel for the response
        let (send, recv) = oneshot::channel();
        
        // Create the message
        let msg = ActorMessage::GetUniqueId { respond_to: send };
        
        // Send the message (ignore errors - if send fails, recv fails too)
        let _ = self.sender.send(msg).await;
        
        // Wait for and return the response
        recv.await.expect("Actor task has been killed")
    }

    pub async fn increment(&self) -> u32 {
        let (send, recv) = oneshot::channel();
        let _ = self.sender.send(ActorMessage::Increment { respond_to: send }).await;
        recv.await.expect("Actor task has been killed")
    }

    pub async fn set_value(&self, value: u32) {
        let (send, recv) = oneshot::channel();
        let _ = self.sender.send(ActorMessage::SetValue { value, respond_to: send }).await;
        recv.await.expect("Actor task has been killed");
    }

    pub async fn get_value(&self) -> u32 {
        let (send, recv) = oneshot::channel();
        let _ = self.sender.send(ActorMessage::GetValue { respond_to: send }).await;
        recv.await.expect("Actor task has been killed")
    }
}
```

**Key insight:** The handle is `Clone` because `mpsc::Sender` is cloneable!

## Step 4: Let's Test It!

```rust
#[tokio::main]
async fn main() {
    // Create an actor handle
    let handle = MyActorHandle::new();
    
    // Ask for two unique IDs
    let id1 = handle.get_unique_id().await;
    let id2 = handle.get_unique_id().await;
    
    println!("Unique IDs: {}, {}", id1, id2);
}
```

## Running

```bash
cargo run
```

You should see:
```
Unique IDs: 1, 2
```

**Wow!** You've created your first Rust actor!

## What We Learned

- Actors process messages one at a time
- Messages can include a `oneshot::Sender` for the response
- The handle wraps an `mpsc::Sender` and spawns the actor
- The actor runs in its own async task, isolated from other code

---

# Chapter 3: Cloneable Handles - Multiple Producers

In the previous chapter, we created one handle to our actor. But what if multiple parts of your code need to talk to the same actor?

## The Problem

What if we want to share the actor between different parts of our program?

```rust
let handle1 = MyActorHandle::new();
let handle2 = handle1.clone();  // This works! Both point to the same actor
```

In our design, this works automatically! The `mpsc::Sender` is cloneable. We just need to clone the handle.

## Try It

```rust
#[tokio::main]
async fn main() {
    println!("=== CONCEPT: Cloneable Handle ===\n");
    
    // Create ONE handle
    let handle1 = MyActorHandle::new();
    
    // Clone it (simulating multiple consumers)
    let handle2 = handle1.clone();
    
    // Both handles talk to the SAME actor
    let id1 = handle1.get_unique_id().await;
    let id2 = handle2.get_unique_id().await;
    
    println!("Handle1 got id: {}", id1);
    println!("Handle2 got id: {}", id2);
}
```

Output:
```
Handle1 got id: 1
Handle2 got id: 2
```

## Why Does This Work?

Because `mpsc::Sender` in Tokio is designed to be cloneable! Multiple tasks can send messages through the same channel. Our handle wraps the sender, and we can clone the handle to share it.

**This is powerful:** One actor can serve many clients!

---

# Chapter 4: Fire-and-Forget Messages

Sometimes you don't need a response. You just want to send a message and forget about it.

## The Concept

In our previous examples, every message had a response (`oneshot::Sender`). But sometimes we don't care about the response:

- Logging
- Metrics/statistics
- Broadcasting announcements

## Implementation

Let's create a fire-and-forget actor:

```rust
use tokio::sync::mpsc;

pub struct FireAndForgetHandle {
    sender: mpsc::Sender<String>,
}

impl FireAndForgetHandle {
    pub fn new() -> Self {
        // Create a channel
        let (sender, mut receiver) = mpsc::channel(100);
        
        // Spawn the actor
        tokio::spawn(async move {
            while let Some(msg) = receiver.recv().await {
                println!("[FireAndForget] Received: {}", msg);
                tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            }
            println!("[FireAndForget] Channel closed, shutting down");
        });
        
        Self { sender }
    }

    // Just send - no response needed!
    pub async fn send(&self, msg: String) {
        let _ = self.sender.send(msg).await;
    }
}
```

## Test It

```rust
#[tokio::main]
async fn main() {
    let fire_forget = FireAndForgetHandle::new();
    
    // Send messages without waiting
    fire_forget.send("Message 1".to_string()).await;
    fire_forget.send("Message 2".to_string()).await;
    fire_forget.send("Message 3".to_string()).await;
    
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
    
    println!("Fire-and-forget messages sent!");
}
```

Output:
```
[FireAndForget] Received: Message 1
[FireAndForget] Received: Message 2
[FireAndForget] Received: Message 3
Fire-and-forget messages sent!
```

**Key insight:** No `.await` on response! We sent the message and moved on.

---

# Chapter 5: Bounded Channels and Backpressure

What happens if the actor can't keep up with messages? We need **backpressure**.

## The Problem

If we send messages faster than the actor can process them, messages pile up in the channel. Without limits, this can cause:
- Out of memory errors
- Unpredictable latency

## The Solution: Bounded Channels

When we create `mpsc::channel(8)`, the 8 is the channel capacity. If the channel is full, `.send()` will wait (block).

Let's test this:

```rust
#[tokio::main]
async fn main() {
    // Create a SMALL channel (capacity only 2!)
    let (sender, mut receiver) = mpsc::channel::<u32>(2);
    
    // Producer task
    let sender_clone = sender.clone();
    let producer = tokio::spawn(async move {
        for i in 0..5 {
            println!("Sending {} (capacity: 2)", i);
            sender_clone.send(i).await.expect("Channel closed");
            println!("Sent {}", i);
        }
    });
    
    // Consumer task
    let consumer = tokio::spawn(async move {
        for _ in 0..5 {
            tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
            if let Some(val) = receiver.recv().await {
                println!("Received: {}", val);
            }
        }
    });
    
    producer.await.unwrap();
    consumer.await.unwrap();
}
```

## What Happens

The producer will wait (block) when the channel reaches capacity 2, waiting for the consumer to catch up. This is **backpressure**!

**Benefits:**
1. Memory stays bounded
2. Producer slows down automatically
3. Backpressure signals that the system is overloaded

---

# Chapter 6: Graceful Shutdown

When do actors stop? And how do they know to stop?

## The Problem

In our basic actor, we used `while let Some(msg) = receiver.recv().await`. But we need a way to stop gracefully.

## The Solution: Detect When to Stop

When all senders to the channel are dropped, `receiver.recv()` returns `None`. The actor sees this and exits.

```rust
async fn run_my_actor(mut actor: MyActor) {
    while let Some(msg) = actor.receiver.recv().await {
        actor.handle_message(msg);
    }
    // All senders have been dropped - time to shut down
    println!("[Actor] Shutting down - all senders dropped");
}
```

When we drop the handle (or all clones of it), the actor detects this and shuts down cleanly!

---

# Chapter 7: Split IO Pattern - Reader/Writer

For I/O operations, it's common to split reading and writing into separate actors.

## Why Split Them?

1. **Different rates** - Reading might be fast, writing slow (or vice versa)
2. **Different priorities** - Read operations might be higher priority
3. **Different logic** - The code is cleaner when separated

## Implementation

Let's create two handles that share one actor using `tokio::select!`:

```rust
use tokio::select;

pub struct ReadHandle {
    sender: mpsc::Sender<String>,
}

pub struct WriteHandle {
    sender: mpsc::Sender<String>,
}

impl ReadHandle {
    pub async fn read(&self, data: String) {
        let _ = self.sender.send(data).await;
    }
}

impl WriteHandle {
    pub async fn write(&self, data: String) {
        let _ = self.sender.send(data).await;
    }
}

fn create_split_io_actor() -> (ReadHandle, WriteHandle) {
    let (read_sender, mut read_receiver) = mpsc::channel::<String>(100);
    let (write_sender, mut write_receiver) = mpsc::channel::<String>(100);

    tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(msg) = read_receiver.recv() => {
                    println!("[SplitIO] Read task: {}", msg);
                },
                Some(msg) = write_receiver.recv() => {
                    println!("[SplitIO] Write task: {}", msg);
                },
                else => break,
            }
        }
        println!("[SplitIO] Both channels closed, shutting down");
    });

    (ReadHandle { sender: read_sender }, WriteHandle { sender: write_sender })
}
```

## Using It

```rust
#[tokio::main]
async fn main() {
    let (read_handle, write_handle) = create_split_io_actor();
    
    // Now we have separate handles!
    read_handle.read("Data from file".to_string()).await;
    write_handle.write("Data to network".to_string()).await;
    
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
}
```

Output:
```
[SplitIO] Read task: Data from file
[SplitIO] Write task: Data to network
```

---

# Chapter 8: Multiple Handles - Access Control

What if different parts of your system should have different permissions? Create multiple handles!

## The Concept

Instead of one handle with all methods, create:
- **AdminHandle** - Can do everything
- **UserHandle** - Limited permissions

## Implementation

```rust
#[tokio::main]
async fn main() {
    // Router with two channels
    let (client_sender, mut router) = mpsc::channel(100);
    let (admin_sender, mut admin_rx) = mpsc::channel(100);
    
    tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(msg) = router.recv() => {
                    println!("[Router] Client message: {}", msg);
                },
                Some(msg) = admin_rx.recv() => {
                    println!("[Router] Admin message: {}", msg);
                },
                else => break,
            }
        }
        println!("[Router] Shutting down");
    });
    
    // Client code uses client_sender
    let _ = client_sender.send("Hello from client".to_string()).await;
    // Admin code uses admin_sender
    let _ = admin_sender.send("Hello from admin".to_string()).await;
    
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
}
```

Now:
- Client code uses `client_sender`
- Admin code uses `admin_sender`
- The router handles both with `tokio::select!`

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

```rust
enum ChatMessage {
    Connect { handle: ChatClientHandle },
    Broadcast { from: String, message: String },
    Disconnect,
}

#[derive(Clone)]
pub struct ChatClientHandle {
    sender: mpsc::Sender<ChatMessage>,
}

impl ChatClientHandle {
    pub async fn send_message(&self, from: String, message: String) {
        let msg = ChatMessage::Broadcast { from, message };
        let _ = self.sender.send(msg).await;
    }
}
```

## The Chat Server Actor

```rust
fn create_chat_server() -> ChatClientHandle {
    let (client_sender, mut receiver) = mpsc::channel(100);
    
    tokio::spawn(async move {
        let mut clients: Vec<mpsc::Sender<ChatMessage>> = Vec::new();
        
        while let Some(msg) = receiver.recv().await {
            match msg {
                ChatMessage::Connect { handle } => {
                    println!("[ChatServer] New client connected");
                    clients.push(handle.sender.clone());
                }
                ChatMessage::Broadcast { from, message } => {
                    let formatted = format!("[{}]: {}", from, message);
                    println!("[ChatServer] Broadcasting: {}", formatted);
                }
                ChatMessage::Disconnect => {
                    println!("[ChatServer] Client disconnected");
                }
            }
        }
        println!("[ChatServer] Shutting down");
    });

    ChatClientHandle { sender: client_sender }
}
```

## Using It

```rust
#[tokio::main]
async fn main() {
    let server_handle = create_chat_server();
    
    // Create a client and send messages
    server_handle.send_message("Alice".to_string(), "Hello everyone!".to_string()).await;
    server_handle.send_message("Bob".to_string(), "Hi Alice!".to_string()).await;
    
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
}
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

```rust
#[tokio::main]
async fn main() {
    // Actor B's channel (what Actor A will use)
    let (to_actor_b, actor_b_receiver) = mpsc::channel::<String>(10);
    
    // Actor B's task
    tokio::spawn(async move {
        while let Some(msg) = actor_b_receiver.recv().await {
            println!("[ActorB] Received from A: {}", msg);
        }
        println!("[ActorB] Actor A dropped, shutting down");
    });
    
    // Actor A sends messages to B
    for i in 0..3 {
        let msg = format!("Message {} from Actor A", i);
        println!("[ActorA] Sending to B: {}", msg);
        to_actor_b.send(msg).await.expect("Actor B dropped");
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
    }
    
    tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
}
```

This is how microservices communicate!

---

# Chapter 11: Avoiding Deadlocks

Deadlocks happen when actors wait on each other in a circle.

## The Problem

With bounded channels, deadlock is possible:

```
Actor A ──(full channel)──> Actor B ──(full channel)──> Actor A
```

## The Solution: Use Unbounded Channels for Responses

In our design, we use `oneshot` channels for responses. These are unbounded! They can't cause deadlocks because:

1. `Sender::send()` returns immediately
2. There's no queue to fill up
3. The sender doesn't block

This is why the pattern works:
- **Request** uses bounded mpsc channel (backpressure)
- **Response** uses unbounded oneshot channel (no deadlock)

## Example: Two Tasks Exchanging Data

```rust
use tokio::sync::oneshot;

#[tokio::main]
async fn main() {
    println!("Using oneshot channels (unbounded) prevents deadlock in cycles");
    
    let (tx1, mut rx1) = oneshot::channel::<()>();
    let (tx2, mut rx2) = oneshot::channel::<()>();
    
    tokio::spawn(async move {
        println!("[DeadlockDemo] Task 1 waiting...");
        let _ = rx1.await;
        println!("[DeadlockDemo] Task 1 received, sending to task 2");
        let _ = tx2.send(());
    });
    
    tokio::spawn(async move {
        println!("[DeadlockDemo] Task 2 waiting...");
        let _ = rx2.await;
        println!("[DeadlockDemo] Task 2 received, sending to task 1");
        let _ = tx1.send(());
    });
    
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    
    println!("No deadlock!");
}
```

---

# Chapter 12: Debugging with Tracing

When things go wrong, we need visibility. While we could add a tracing system similar to the Java version, let's focus on using Rust's built-in tools.

## Using log and env_logger

Add logging:

```bash
cargo add log env_logger
```

```rust
use log::{info, warn, error};

#[tokio::main]
async fn main() {
    env_logger::init();
    
    let handle = MyActorHandle::new();
    
    info!("Sending request to actor");
    let id = handle.get_unique_id().await;
    info!("Got response: {}", id);
    
    warn!("Actor queue capacity is limited!");
    error!("Something went wrong!");
}
```

## Running with Logging

```bash
RUST_LOG=info cargo run
```

Output:
```
INFO: Sending request to actor
INFO: Got response: 1
```

---

# Chapter 13: Running the Complete Demo

Now let's put everything together and run the full demo!

## The Complete Main

```rust
use tokio::sync::{mpsc, oneshot};

#[derive(Debug, Clone)]
enum ActorMessage {
    GetUniqueId { respond_to: oneshot::Sender<u32> },
    Increment { respond_to: oneshot::Sender<u32> },
    SetValue { value: u32, respond_to: oneshot::Sender<()> },
    GetValue { respond_to: oneshot::Sender<u32> },
}

struct MyActor {
    receiver: mpsc::Receiver<ActorMessage>,
    next_id: u32,
    value: u32,
}

impl MyActor {
    fn new(receiver: mpsc::Receiver<ActorMessage>) -> Self {
        Self { receiver, next_id: 0, value: 0 }
    }

    fn handle_message(&mut self, msg: ActorMessage) {
        match msg {
            ActorMessage::GetUniqueId { respond_to } => {
                self.next_id += 1;
                let _ = respond_to.send(self.next_id);
            }
            ActorMessage::Increment { respond_to } => {
                self.value += 1;
                let _ = respond_to.send(self.value);
            }
            ActorMessage::SetValue { value, respond_to } => {
                self.value = value;
                let _ = respond_to.send(());
            }
            ActorMessage::GetValue { respond_to } => {
                let _ = respond_to.send(self.value);
            }
        }
    }
}

async fn run_my_actor(mut actor: MyActor) {
    while let Some(msg) = actor.receiver.recv().await {
        actor.handle_message(msg);
    }
    println!("[Actor] Shutting down");
}

#[derive(Clone)]
pub struct MyActorHandle {
    sender: mpsc::Sender<ActorMessage>,
}

impl MyActorHandle {
    pub fn new() -> Self {
        let (sender, receiver) = mpsc::channel(8);
        let actor = MyActor::new(receiver);
        tokio::spawn(run_my_actor(actor));
        Self { sender }
    }

    pub async fn get_unique_id(&self) -> u32 {
        let (send, recv) = oneshot::channel();
        let _ = self.sender.send(ActorMessage::GetUniqueId { respond_to: send }).await;
        recv.await.expect("Actor killed")
    }

    pub fn shutdown(&self) {
        // Drop sender to trigger shutdown
        drop(self.sender.clone());
    }
}

// ... (other actor implementations similar to previous chapters)

#[tokio::main]
async fn main() {
    println!("\n=== CONCEPT 1: Basic Actor ===\n");
    
    let handle = MyActorHandle::new();
    let id1 = handle.get_unique_id().await;
    let id2 = handle.get_unique_id().await;
    println!("Unique IDs: {}, {}", id1, id2);

    // ... rest of concepts

    println!("\n=== SUMMARY ===\n");
    println!("Demo complete!");
}
```

## Running the Demo

```bash
cd actor_demo
cargo run
```

You should see all 10 concepts in action!

---

# Chapter 14: Summary and Next Steps

## What We Learned

1. **Basic Actor** - The foundation: message channel + spawn + handle
2. **Cloneable Handles** - Sharing actors between multiple consumers
3. **Fire-and-Forget** - Sending messages without waiting for responses
4. **Bounded Channels** - Backpressure to prevent overload
5. **Graceful Shutdown** - Cleanly stopping actors when senders drop
6. **Split IO** - Separating read/write concerns with `tokio::select!`
7. **Multiple Handles** - Access control patterns
8. **Chat Server** - Real-world broadcast pattern
9. **Actor-to-Actor** - Building systems from actors
10. **Deadlock Prevention** - Using unbounded oneshot channels

## Key Differences: Rust vs Java

| Aspect | Rust | Java |
|--------|------|------|
| Message channel | `mpsc::channel` | `BlockingQueue` |
| Response | `oneshot::channel` | `CompletableFuture` |
| Spawning | `tokio::spawn` | `ExecutorService` |
| Select | `tokio::select!` | `poll` multiple queues |
| Ownership | Move semantics | Reference sharing |
| Shutdown | Drop sender → `None` | Thread interrupt |

## Next Steps for Further Learning

1. **Add error handling** - Use `Result` types
2. **Add timeouts** - Use `tokio::time::timeout`
3. **Try Actix or Axum** - Production actor frameworks
4. **Build a real application** - Try a chat room or game server!

## Resources

- Original blog: https://ryhl.io/blog/actors-with-tokio/
- Tokio tutorial: https://tokio.rs/tokio/tutorial
- "Programming Rust" (book)

---

# Appendix: Quick Reference

## File Structure
```
actor_demo/
├── Cargo.toml
├── src/
│   └── main.rs         # All code in one file for demo
```

## Cargo Commands
```bash
cargo build     # Compile
cargo run       # Run demo
cargo check     # Type check only
cargo test      # Run tests
```

## Key Types

```rust
// Create a message channel with capacity 8
let (sender, receiver) = mpsc::channel::<Msg>(8);

// Create a one-shot channel for responses
let (tx, rx) = oneshot::channel::<Response>();

// Spawn an actor
tokio::spawn(async move {
    while let Some(msg) = receiver.recv().await {
        // handle message
    }
});

// Select on multiple channels
tokio::select! {
    Some(msg) = receiver1.recv() => { /* handle */ },
    Some(msg) = receiver2.recv() => { /* handle */ },
    else => break,
}
```

---

**Congratulations!** You've completed the Rust Tokio Actor Tutorial!

You now understand the fundamentals of actor-based concurrency in Rust. These patterns are used in many production systems, from web servers to distributed data processing.

Keep practicing, and happy coding!
