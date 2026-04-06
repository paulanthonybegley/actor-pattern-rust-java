use tokio::sync::{mpsc, oneshot};

#[derive(Debug)]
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
        Self {
            receiver,
            next_id: 0,
            value: 0,
        }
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
    println!("[Actor] Shutting down - all senders dropped");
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
        let msg = ActorMessage::GetUniqueId { respond_to: send };
        let _ = self.sender.send(msg).await;
        recv.await.expect("Actor task has been killed")
    }

    pub async fn increment(&self) -> u32 {
        let (send, recv) = oneshot::channel();
        let msg = ActorMessage::Increment { respond_to: send };
        let _ = self.sender.send(msg).await;
        recv.await.expect("Actor task has been killed")
    }

    pub async fn set_value(&self, value: u32) {
        let (send, recv) = oneshot::channel();
        let msg = ActorMessage::SetValue { value, respond_to: send };
        let _ = self.sender.send(msg).await;
        recv.await.expect("Actor task has been killed")
    }

    pub async fn get_value(&self) -> u32 {
        let (send, recv) = oneshot::channel();
        let msg = ActorMessage::GetValue { respond_to: send };
        let _ = self.sender.send(msg).await;
        recv.await.expect("Actor task has been killed")
    }
}

#[derive(Clone)]
pub struct FireAndForgetHandle {
    sender: mpsc::Sender<String>,
}

impl FireAndForgetHandle {
    pub fn new() -> Self {
        let (sender, mut receiver) = mpsc::channel(100);
        tokio::spawn(async move {
            while let Some(msg) = receiver.recv().await {
                println!("[FireAndForget] Received: {}", msg);
                tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            }
            println!("[FireAndForget] Channel closed, shutting down");
        });
        Self { sender }
    }

    pub async fn send(&self, msg: String) {
        let _ = self.sender.send(msg).await;
    }
}

#[derive(Clone)]
pub struct ReadHandle {
    sender: mpsc::Sender<String>,
}

#[derive(Clone)]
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

enum ChatMessage {
    #[allow(dead_code)]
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

    pub async fn disconnect(&self) {
        let _ = self.sender.send(ChatMessage::Disconnect).await;
    }
}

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
                    clients.retain(|client| {
                        let _ = client.try_send(ChatMessage::Broadcast { 
                            from: from.clone(), 
                            message: message.clone() 
                        });
                        true
                    });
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

#[tokio::main]
async fn main() {
    println!("\n=== CONCEPT 1: Basic Actor with Request-Response ===\n");
    
    let handle = MyActorHandle::new();
    let id1 = handle.get_unique_id().await;
    let id2 = handle.get_unique_id().await;
    println!("Unique IDs: {}, {}", id1, id2);

    println!("\n=== CONCEPT 2: Cloneable Handle (Multiple Producers) ===\n");
    
    let handle1 = MyActorHandle::new();
    let handle2 = handle1.clone();
    
    let id3 = handle1.get_unique_id().await;
    let id4 = handle2.get_unique_id().await;
    println!("Handle1 got id: {}, Handle2 got id: {}", id3, id4);

    println!("\n=== CONCEPT 3: Fire-and-Forget Messages (No Response) ===\n");
    
    let fire_forget = FireAndForgetHandle::new();
    fire_forget.send("Message 1".to_string()).await;
    fire_forget.send("Message 2".to_string()).await;
    fire_forget.send("Message 3".to_string()).await;
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
    println!("Fire-and-forget messages sent without waiting for response");

    println!("\n=== CONCEPT 4: Bounded Channel (Backpressure) ===\n");
    
    let small_channel = {
        let (sender, mut receiver) = mpsc::channel::<u32>(2);
        
        tokio::spawn(async move {
            for _i in 0..5u32 {
                if let Some(val) = receiver.recv().await {
                    println!("[Bounded] Received: {}", val);
                }
            }
        });
        
        sender
    };
    
    for i in 0..3 {
        println!("[Bounded] Sending {} (channel capacity: 2)", i);
        small_channel.send(i).await.expect("Channel should have capacity");
    }
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    println!("\n=== CONCEPT 5: Graceful Shutdown Detection ===\n");
    
    println!("Creating actor that will detect shutdown when handle is dropped...");
    let handle = MyActorHandle::new();
    let _ = handle.get_unique_id().await;
    println!("Handle dropped - actor will detect no more senders and shutdown");
    drop(handle);
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    println!("\n=== CONCEPT 6: Split IO Actor (Reader/Writer pattern) ===\n");
    
    let (read_handle, write_handle) = create_split_io_actor();
    read_handle.read("Read data: hello".to_string()).await;
    write_handle.write("Write data: world".to_string()).await;
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    println!("\n=== CONCEPT 7: Multiple Handles for One Actor (Access Control) ===\n");
    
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
    
    let _ = client_sender.send("Hello from client".to_string()).await;
    let _ = admin_sender.send("Hello from admin".to_string()).await;
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    println!("\n=== CONCEPT 8: Chat Server Actor (Real-world Pattern) ===\n");
    
    let server_handle = create_chat_server();
    server_handle.send_message("Alice".to_string(), "Hello everyone!".to_string()).await;
    server_handle.send_message("Bob".to_string(), "Hi Alice!".to_string()).await;
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    println!("\n=== CONCEPT 9: Actors Sending to Other Actors ===\n");
    
    let (to_actor_b, mut actor_b_receiver) = mpsc::channel::<String>(10);
    
    let actor_a_handle = {
        let sender = to_actor_b.clone();
        tokio::spawn(async move {
            for i in 0..3 {
                let msg = format!("Message {} from Actor A", i);
                println!("[ActorA] Sending to B: {}", msg);
                sender.send(msg).await.expect("Actor B dropped");
                tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
            }
        });
        MyActorHandle::new()
    };
    
    tokio::spawn(async move {
        while let Some(msg) = actor_b_receiver.recv().await {
            println!("[ActorB] Received from A: {}", msg);
        }
        println!("[ActorB] Actor A dropped, shutting down");
    });
    
    let _ = actor_a_handle.get_unique_id().await;
    tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;

    println!("\n=== CONCEPT 10: Avoiding Deadlocks with Unbounded Channels ===\n");
    
    println!("Using oneshot channels (unbounded) prevents deadlock in cycles");
    let (tx1, rx1) = oneshot::channel::<()>();
    let (tx2, rx2) = oneshot::channel::<()>();
    
    tokio::spawn(async move {
        println!("[DeadlockDemo] Task 1 sending first...");
        tx1.send(()).expect("rx1 dropped");
        println!("[DeadlockDemo] Task 1 sent, waiting for response...");
        let _ = rx1.await;
        println!("[DeadlockDemo] Task 1 received response!");
    });
    
    tokio::spawn(async move {
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
        println!("[DeadlockDemo] Task 2 receiving...");
        let _ = rx2.await;
        println!("[DeadlockDemo] Task 2 received, sending to task 1");
        let _ = tx2.send(());
    });
    
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    println!("\n=== SUMMARY ===\n");
    println!("All actor patterns demonstrated:");
    println!("1. Basic actor with message enum and handle");
    println!("2. Cloneable handles via mpsc channel");
    println!("3. Fire-and-forget messages (no oneshot response)");
    println!("4. Bounded channels for backpressure");
    println!("5. Graceful shutdown via receiver drop detection");
    println!("6. Split IO pattern (reader/writer tasks)");
    println!("7. Multiple handles for access control");
    println!("8. Chat server as real-world actor example");
    println!("9. Actors communicating with other actors");
    println!("10. Deadlock prevention using oneshot (unbounded) channels");
    println!("\nDemo complete!");
}
