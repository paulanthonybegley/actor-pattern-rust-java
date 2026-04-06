package com.actor.demo;

import java.util.concurrent.*;

public class Main {
    public static void main(String[] args) throws Exception {
        System.out.println("\n=== CONCEPT 1: Basic Actor with Request-Response ===\n");
        
        var handle = new MyActorHandle();
        int id1 = handle.getUniqueId().get();
        int id2 = handle.getUniqueId().get();
        System.out.println("Unique IDs: " + id1 + ", " + id2);

        System.out.println("\n=== CONCEPT 2: Cloneable Handle (Multiple Producers) ===\n");
        
        var handle1 = new MyActorHandle();
        var handle2 = handle1;
        
        int id3 = handle1.getUniqueId().get();
        int id4 = handle2.getUniqueId().get();
        System.out.println("Handle1 got id: " + id3 + ", Handle2 got id: " + id4);

        System.out.println("\n=== CONCEPT 3: Fire-and-Forget Messages (No Response) ===\n");
        
        var fireForget = new FireAndForgetHandle();
        fireForget.send("Message 1");
        fireForget.send("Message 2");
        fireForget.send("Message 3");
        Thread.sleep(500);
        fireForget.signalShutdown();
        System.out.println("Fire-and-forget messages sent without waiting for response");

        System.out.println("\n=== CONCEPT 4: Bounded Channel (Backpressure) ===\n");
        
        var smallChannel = new LinkedBlockingQueue<Integer>(2);
        
        Thread receiverThread = new Thread(() -> {
            for (int i = 0; i < 3; i++) {
                try {
                    Integer val = smallChannel.take();
                    System.out.println("[Bounded] Received: " + val);
                } catch (InterruptedException e) {
                    break;
                }
            }
        });
        receiverThread.start();
        
        for (int i = 0; i < 3; i++) {
            System.out.println("[Bounded] Sending " + i + " (channel capacity: 2)");
            smallChannel.put(i);
        }
        receiverThread.join();

        System.out.println("\n=== CONCEPT 5: Graceful Shutdown Detection ===\n");
        
        System.out.println("Creating actor that will detect shutdown when handle is dropped...");
        var handle3 = new MyActorHandle();
        handle3.getUniqueId().get();
        System.out.println("Handle dropped - actor will detect no more senders and shutdown");
        handle3.shutdown();
        Thread.sleep(100);

        System.out.println("\n=== CONCEPT 6: Split IO Actor (Reader/Writer pattern) ===\n");
        
        var readChannel = new LinkedBlockingQueue<String>(100);
        var writeChannel = new LinkedBlockingQueue<String>(100);
        var splitIO = new SplitIOActor(readChannel, writeChannel);
        var executor = Executors.newSingleThreadExecutor();
        executor.execute(splitIO);
        
        new ReadHandle(readChannel).read("Read data: hello");
        new WriteHandle(writeChannel).write("Write data: world");
        Thread.sleep(100);
        executor.shutdownNow();

        System.out.println("\n=== CONCEPT 7: Multiple Handles for One Actor (Access Control) ===\n");
        
        var routerChannel = new LinkedBlockingQueue<String>(100);
        var adminChannel = new LinkedBlockingQueue<String>(100);
        
        Thread routerThread = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    String msg = routerChannel.poll(100, TimeUnit.MILLISECONDS);
                    if (msg != null) {
                        System.out.println("[Router] Client message: " + msg);
                    }
                    String adminMsg = adminChannel.poll(100, TimeUnit.MILLISECONDS);
                    if (adminMsg != null) {
                        System.out.println("[Router] Admin message: " + adminMsg);
                    }
                } catch (InterruptedException e) {
                    break;
                }
            }
            System.out.println("[Router] Shutting down");
        });
        routerThread.start();
        
        routerChannel.put("Hello from client");
        adminChannel.put("Hello from admin");
        Thread.sleep(100);
        routerThread.interrupt();

        System.out.println("\n=== CONCEPT 8: Chat Server Actor (Real-world Pattern) ===\n");
        
        var chatServerChannel = new LinkedBlockingQueue<ChatMessage>(100);
        var chatServer = new ChatServer(chatServerChannel);
        var chatExecutor = Executors.newSingleThreadExecutor();
        chatExecutor.execute(chatServer);
        
        var clientHandle = new ChatClientHandle(chatServerChannel);
        clientHandle.sendMessage("Alice", "Hello everyone!");
        Thread.sleep(50);
        clientHandle.sendMessage("Bob", "Hi Alice!");
        Thread.sleep(50);
        chatServer.shutdown();
        Thread.sleep(50);
        chatExecutor.shutdownNow();

        System.out.println("\n=== CONCEPT 9: Actors Sending to Other Actors ===\n");
        
        var actorBChannel = new LinkedBlockingQueue<String>(10);
        
        Thread actorBThread = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    String msg = actorBChannel.poll(100, TimeUnit.MILLISECONDS);
                    if (msg != null) {
                        if ("__SHUTDOWN__".equals(msg)) {
                            break;
                        }
                        System.out.println("[ActorB] Received from A: " + msg);
                    }
                } catch (InterruptedException e) {
                    break;
                }
            }
            System.out.println("[ActorB] Actor A dropped, shutting down");
        });
        actorBThread.start();
        
        var actorAHandle = new MyActorHandle();
        for (int i = 0; i < 3; i++) {
            String msg = "Message " + i + " from Actor A";
            System.out.println("[ActorA] Sending to B: " + msg);
            actorBChannel.put(msg);
            Thread.sleep(50);
        }
        
        actorAHandle.getUniqueId().get();
        actorBChannel.add("__SHUTDOWN__");
        Thread.sleep(50);
        actorBThread.interrupt();
        Thread.sleep(200);

        System.out.println("\n=== CONCEPT 10: Avoiding Deadlocks with Unbounded Channels ===\n");
        
        System.out.println("Using CompletableFuture (unbounded) prevents deadlock in cycles");
        CompletableFuture<String> result1 = new CompletableFuture<>();
        CompletableFuture<String> result2 = new CompletableFuture<>();
        
        Thread t1 = new Thread(() -> {
            System.out.println("[DeadlockDemo] Task 1: Completing future...");
            result1.complete("Response from Task 1");
            System.out.println("[DeadlockDemo] Task 1: Waiting for Task 2...");
            try {
                String r = result2.get();
                System.out.println("[DeadlockDemo] Task 1 received: " + r);
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
        
        Thread t2 = new Thread(() -> {
            try {
                Thread.sleep(10);
                System.out.println("[DeadlockDemo] Task 2: Waiting for Task 1...");
                String r = result1.get();
                System.out.println("[DeadlockDemo] Task 2 received: " + r);
                result2.complete("Response from Task 2");
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
        
        t1.start();
        t2.start();
        t1.join();
        t2.join();
        System.out.println("No deadlock - CompletableFuture is unbounded");

        System.out.println("\n=== SUMMARY ===\n");
        System.out.println("All actor patterns demonstrated:");
        System.out.println("1. Basic actor with message enum and handle");
        System.out.println("2. Cloneable handles via BlockingQueue");
        System.out.println("3. Fire-and-forget messages (no CompletableFuture response)");
        System.out.println("4. Bounded channels for backpressure");
        System.out.println("5. Graceful shutdown via thread interrupt");
        System.out.println("6. Split IO pattern (reader/writer tasks)");
        System.out.println("7. Multiple handles for access control");
        System.out.println("8. Chat server as real-world actor example");
        System.out.println("9. Actors communicating with other actors");
        System.out.println("10. Deadlock prevention using CompletableFuture (unbounded)");
        System.out.println("\nDemo complete!");
        
        Tracer.INSTANCE.close();
        System.exit(0);
    }
}
