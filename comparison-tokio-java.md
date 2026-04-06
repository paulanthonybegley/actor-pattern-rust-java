# Tokio (Rust) vs Java 17 Actor Patterns

This document compares the actor patterns from the [Ryhl.io blog post](https://ryhl.io/blog/actors-with-tokio/) implemented in both Rust (Tokio) and Java 17.

## Options Considered

### Option A: Pure Java 17 (No Dependencies) ✓ CHOSEN
- `ExecutorService` for actor thread pool
- `LinkedBlockingQueue` for message channel
- `CompletableFuture` for request-response
- **Pros:** Zero dependencies, pure JDK, idiomatic Java
- **Pros:** `BlockingQueue` semantics are well-understood
- **Cons:** More verbose than Rust
- **Cons:** No built-in `select!` equivalent (must poll multiple queues)

### Option B: With Akka-style Library
- Libraries: **Axum**, **Virtually**, **Quarkus Vert.x**
- **Pros:** Battle-tested, feature-rich
- **Cons:** External dependency, heavier runtime
- **Cons:** May be overkill for simple use cases

### Option C: With Spring Integration
- `@MessagingGateway` + `@ServiceActivator`
- **Pros:** Well-tested, good enterprise integration
- **Cons:** Heavy framework, requires Spring Boot
- **Cons:** Not suitable for lightweight microservices

## Why Option A Was Chosen

1. **No external dependencies** - Matches the "no libraries" approach of the original blog post
2. **Direct semantic mapping** - Java's `BlockingQueue` ≈ Rust's `mpsc::channel`
3. **Educational value** - Shows the underlying patterns without abstraction
4. **Portability** - Runs anywhere Java 17+ is available

## Mapping: Rust Tokio → Java 17

| Concept | Rust (Tokio) | Java 17 |
|---------|--------------|---------|
| Spawn actor | `tokio::spawn(async { ... })` | `Executors.newSingleThreadExecutor()` |
| Message channel | `mpsc::channel<T>(capacity)` | `LinkedBlockingQueue<T>(capacity)` |
| Request-response | `oneshot::channel<T>()` | `CompletableFuture<T>()` |
| Cloneable handle | `#[derive(Clone)]` on handle | Shared reference to `BlockingQueue` |
| Select on channels | `tokio::select!` | Poll multiple queues in loop |
| Shutdown signal | Drop sender → `recv()` returns `None` | Interrupt thread / send poison pill |
| Fire-and-forget | `mpsc::Sender::send(msg)` | `BlockingQueue.add(msg)` |
| Actor state | Struct with `&mut self` | Object fields |

## Key Differences

### 1. Ownership Model
- **Rust:** Ownership moves with messages; actor owns its state
- **Java:** Reference semantics; actor is a shared object

### 2. Lifetime Management
- **Rust:** Lifetimes ensure no use-after-free; `'static` for spawned tasks
- **Java:** GC handles memory; thread lifecycle must be managed manually

### 3. Select Equivalent
- **Rust:** `tokio::select!` concurrently waits on multiple futures
- **Java:** Must manually poll multiple queues (or use `Selector` with NIO)

### 4. Error Handling
- **Rust:** Result types and `?` operator
- **Java:** Exceptions; `CompletableFuture.completeExceptionally()`

### 5. Shutdown Detection
- **Rust:** All senders dropped → `receiver.recv()` returns `None`
- **Java:** Thread interrupt or poison pill pattern

## Code Comparison Example

### Rust (Basic Actor)
```rust
#[derive(Clone)]
pub struct MyActorHandle {
    sender: mpsc::Sender<ActorMessage>,
}

impl MyActorHandle {
    pub async fn get_unique_id(&self) -> u32 {
        let (send, recv) = oneshot::channel();
        self.sender.send(ActorMessage::GetUniqueId { respond_to: send }).await;
        recv.await.expect("Actor killed")
    }
}
```

### Java 17 (Basic Actor)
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

    public CompletableFuture<Integer> getUniqueId() {
        CompletableFuture<Integer> response = new CompletableFuture<>();
        sender.add(new ActorMessage.GetUniqueId(response));
        return response;
    }
}
```

## Trade-offs

| Aspect | Rust Advantage | Java Advantage |
|--------|---------------|----------------|
| Memory | No GC overhead | Familiar GC model |
| Concurrency | Fearless concurrency | Thread-per-actor is standard |
| Type Safety | Enums exhaustive matching | Pattern matching (preview) |
| Async | Native async/await | Blocking is acceptable |
| Ecosystem | Tokio is lightweight | Rich JDK libraries |

## Conclusion

Both languages can implement the actor pattern effectively. Rust's type system provides more compile-time guarantees, while Java's GC and blocking I/O model is more forgiving. The choice depends on your team's expertise and system requirements.

For **learning/educational purposes** or **minimal dependencies**, Option A (pure Java 17) is recommended.

For **production systems** requiring resilience and clustering, consider **Akka/Java** or similar frameworks.
