package com.actor.demo;

import java.util.concurrent.*;
import java.util.concurrent.Flow.*;

public class Main {
    public static void main(String[] args) throws Exception {
        System.out.println("\n=== CONCEPT 1: Basic Actor with Flow API ===\n");
        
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

        System.out.println("\n=== CONCEPT 3: Fire-and-Forget Messages (Flow API) ===\n");
        
        var fireForget = new FireAndForgetHandle();
        fireForget.send("Message 1");
        fireForget.send("Message 2");
        fireForget.send("Message 3");
        Thread.sleep(500);
        fireForget.signalShutdown();
        fireForget.shutdown();
        Thread.sleep(100);

        System.out.println("\n=== CONCEPT 4: Bounded Channel (Flow Backpressure) ===\n");
        
        var smallChannel = new SubmissionPublisher<Integer>(Executors.newSingleThreadExecutor(), 2);
        
        Thread receiverThread = new Thread(() -> {
            smallChannel.subscribe(new Subscriber<Integer>() {
                private Subscription subscription;
                
                @Override
                public void onSubscribe(Subscription subscription) {
                    this.subscription = subscription;
                    subscription.request(1);
                }

                @Override
                public void onNext(Integer val) {
                    System.out.println("[Bounded] Received: " + val);
                    subscription.request(1);
                }

                @Override
                public void onError(Throwable t) {}

                @Override
                public void onComplete() {}
            });
        });
        receiverThread.start();
        
        for (int i = 0; i < 3; i++) {
            System.out.println("[Bounded] Sending " + i + " (capacity: 2)");
            smallChannel.offer(i, 1, TimeUnit.MILLISECONDS, (p, m) -> {
                System.out.println("[Bounded] Backpressure applied!");
                return false;
            });
        }
        
        Thread.sleep(100);
        smallChannel.close();
        receiverThread.join();

        System.out.println("\n=== CONCEPT 5: Graceful Shutdown (Flow Cancellation) ===\n");
        
        System.out.println("Creating actor that will detect shutdown when subscription is cancelled...");
        var handle3 = new MyActorHandle();
        handle3.getUniqueId().get();
        System.out.println("Shutting down handle...");
        handle3.shutdown();
        Thread.sleep(100);

        System.out.println("\n=== CONCEPT 6: Split IO Actor (Reader/Writer) ===\n");
        
        var readPublisher = new SubmissionPublisher<String>(Executors.newSingleThreadExecutor(), 100);
        var writePublisher = new SubmissionPublisher<String>(Executors.newSingleThreadExecutor(), 100);
        var splitIO = new SplitIOActor(readPublisher, writePublisher);
        
        new ReadHandle(readPublisher).read("Read data: hello");
        new WriteHandle(splitIO).write("Write data: world");
        
        Thread.sleep(100);
        readPublisher.close();
        writePublisher.close();
        splitIO.stop();

        System.out.println("\n=== CONCEPT 7: Multiple Handles for Access Control ===\n");
        
        var clientPublisher = new SubmissionPublisher<String>(Executors.newSingleThreadExecutor(), 100);
        var adminPublisher = new SubmissionPublisher<String>(Executors.newSingleThreadExecutor(), 100);
        
        Thread routerThread = new Thread(() -> {
            clientPublisher.subscribe(new Subscriber<String>() {
                private Subscription subscription;
                @Override public void onSubscribe(Subscription s) { this.subscription = s; s.request(1); }
                @Override public void onNext(String msg) { System.out.println("[Router] Client: " + msg); subscription.request(1); }
                @Override public void onError(Throwable t) {}
                @Override public void onComplete() {}
            });
            
            adminPublisher.subscribe(new Subscriber<String>() {
                private Subscription subscription;
                @Override public void onSubscribe(Subscription s) { this.subscription = s; s.request(1); }
                @Override public void onNext(String msg) { System.out.println("[Router] Admin: " + msg); subscription.request(1); }
                @Override public void onError(Throwable t) {}
                @Override public void onComplete() {}
            });
        });
        routerThread.start();
        
        clientPublisher.offer("Hello from client", 100, TimeUnit.MILLISECONDS, (p, m) -> false);
        adminPublisher.offer("Hello from admin", 100, TimeUnit.MILLISECONDS, (p, m) -> false);
        
        Thread.sleep(100);
        clientPublisher.close();
        adminPublisher.close();
        routerThread.join();

        System.out.println("\n=== CONCEPT 8: Chat Server Actor (Flow Broadcast) ===\n");
        
        var chatPublisher = new SubmissionPublisher<ChatMessage>(Executors.newSingleThreadExecutor(), 100);
        var chatServer = new ChatServerActor();
        chatPublisher.subscribe(chatServer);
        
        var clientHandle = new ChatClientHandle(chatPublisher);
        clientHandle.sendMessage("Alice", "Hello everyone!");
        Thread.sleep(50);
        clientHandle.sendMessage("Bob", "Hi Alice!");
        Thread.sleep(50);
        
        chatPublisher.close();
        Thread.sleep(100);

        System.out.println("\n=== CONCEPT 9: Actors Sending to Other Actors (Flow Piping) ===\n");
        
        var actorBPublisher = new SubmissionPublisher<String>(Executors.newSingleThreadExecutor(), 10);
        
        Thread actorBThread = new Thread(() -> {
            actorBPublisher.subscribe(new Subscriber<String>() {
                private Subscription subscription;
                @Override public void onSubscribe(Subscription s) { this.subscription = s; s.request(1); }
                @Override public void onNext(String msg) { 
                    System.out.println("[ActorB] Received from A: " + msg); 
                    subscription.request(1); 
                }
                @Override public void onError(Throwable t) {}
                @Override public void onComplete() { System.out.println("[ActorB] Stopped"); }
            });
        });
        actorBThread.start();
        
        var actorAHandle = new MyActorHandle();
        for (int i = 0; i < 3; i++) {
            String msg = "Message " + i + " from Actor A";
            System.out.println("[ActorA] Sending to B: " + msg);
            actorBPublisher.offer(msg, 100, TimeUnit.MILLISECONDS, (p, m) -> false);
            Thread.sleep(50);
        }
        
        actorAHandle.getUniqueId().get();
        actorBPublisher.close();
        Thread.sleep(100);

        System.out.println("\n=== CONCEPT 10: Avoiding Deadlocks with Unbounded Flow ===\n");
        
        System.out.println("Using CompletableFuture (unbounded) prevents deadlock in cycles");
        CompletableFuture<String> task1 = new CompletableFuture<>();
        CompletableFuture<String> task2 = new CompletableFuture<>();
        
        Thread t1 = new Thread(() -> {
            System.out.println("[DeadlockDemo] Task 1: Completing future...");
            task1.complete("Response from Task 1");
            System.out.println("[DeadlockDemo] Task 1: Waiting for Task 2...");
            try {
                String r = task2.get();
                System.out.println("[DeadlockDemo] Task 1 received: " + r);
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
        
        Thread t2 = new Thread(() -> {
            try {
                Thread.sleep(10);
                System.out.println("[DeadlockDemo] Task 2: Waiting for Task 1...");
                String r = task1.get();
                System.out.println("[DeadlockDemo] Task 2 received: " + r);
                task2.complete("Response from Task 2");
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
        System.out.println("All actor patterns demonstrated using Java 17 Flow API:");
        System.out.println("1. Basic actor with Flow.Subscriber");
        System.out.println("2. Multiple producers (SubmissionPublisher)");
        System.out.println("3. Fire-and-forget (Flow without response)");
        System.out.println("4. Bounded channels with backpressure");
        System.out.println("5. Graceful shutdown via Subscription.cancel()");
        System.out.println("6. Split IO pattern");
        System.out.println("7. Multiple handles for access control");
        System.out.println("8. Chat server as real-world actor example");
        System.out.println("9. Actors communicating via Flow piping");
        System.out.println("10. Deadlock prevention using CompletableFuture");
        System.out.println("\nDemo complete!");
        
        Tracer.INSTANCE.close();
        System.exit(0);
    }
}
