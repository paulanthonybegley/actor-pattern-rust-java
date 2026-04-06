# Warning Fixes Explanation

This document explains the warnings that were fixed in the actor demo.

## 1. Unnecessary `mut` on oneshot Receivers

**Warning:**
```
warning: variable does not need to be mutable
   --> src/main.rs:345:15
    |
345 |     let (tx1, mut rx1) = oneshot::channel::<()>();
```

**Explanation:** The `oneshot::Receiver` type implements `Future` directly, meaning `.await` doesn't require `&mut self` - it takes `&self`. Therefore, the receiver doesn't need to be declared as mutable.

**Fix:** Removed `mut` keyword:
```rust
let (tx1, rx1) = oneshot::channel::<()>();
let (tx2, rx2) = oneshot::channel::<()>();
```

## 2. Unused Enum Variant

**Warning:**
```
warning: variant `Connect` is never constructed
   --> src/main.rs:164:5
    |
163 | enum ChatMessage {
164 |     Connect { handle: ChatClientHandle },
```

**Explanation:** The `ChatMessage::Connect` variant was defined as part of the complete chat server pattern (as shown in the blog post), but wasn't used in the demo code. Rust warns about dead code to help catch unused code.

**Fix:** Added `#[allow(dead_code)]` attribute to suppress the warning while keeping the variant for completeness:
```rust
enum ChatMessage {
    #[allow(dead_code)]
    Connect { handle: ChatClientHandle },
    Broadcast { from: String, message: String },
    Disconnect,
}
```

This preserves the full pattern from the blog post without triggering warnings, since the `Connect` variant is a valid part of a real chat server implementation.
