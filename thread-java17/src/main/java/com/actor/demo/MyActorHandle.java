package com.actor.demo;

import java.util.concurrent.Flow;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.SubmissionPublisher;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public class MyActorHandle {
    private final SubmissionPublisher<ActorMessage> publisher;
    private final ExecutorService executor;
    private static final Tracer tracer = Tracer.INSTANCE;
    private static int instanceCount = 0;
    private final int instanceId;

    public MyActorHandle() {
        this.instanceId = ++instanceCount;
        
        this.executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "MyActor-" + instanceId);
            t.setDaemon(true);
            return t;
        });
        
        this.publisher = new SubmissionPublisher<>(executor, Flow.defaultBufferSize());
        
        tracer.traceLifecycle("MyActor-" + instanceId, "Created handle");
        
        MyActor actor = new MyActor(instanceId);
        publisher.subscribe(actor);
    }

    public CompletableFuture<Integer> getUniqueId() {
        CompletableFuture<Integer> response = new CompletableFuture<>();
        ActorMessage msg = ActorMessage.getUniqueId(response);
        
        tracer.traceMessage("MyActor-" + instanceId, "Sending GetUniqueId");
        
        publisher.offer(msg, 1, TimeUnit.MILLISECONDS, (p, m) -> {
            tracer.traceError("MyActor-" + instanceId, "Backpressure", new Exception("Queue full"));
            return false;
        });
        
        return response;
    }

    public CompletableFuture<Integer> increment() {
        CompletableFuture<Integer> response = new CompletableFuture<>();
        ActorMessage msg = ActorMessage.increment(response);
        
        tracer.traceMessage("MyActor-" + instanceId, "Sending Increment");
        
        publisher.offer(msg, 1, TimeUnit.MILLISECONDS, (p, m) -> false);
        
        return response;
    }

    public CompletableFuture<Void> setValue(int value) {
        ActorMessage msg = ActorMessage.setValue(value);
        
        tracer.traceMessage("MyActor-" + instanceId, "Sending SetValue(" + value + ")");
        
        publisher.offer(msg, 1, TimeUnit.MILLISECONDS, (p, m) -> false);
        
        return CompletableFuture.completedFuture(null);
    }

    public CompletableFuture<Integer> getValue() {
        CompletableFuture<Integer> response = new CompletableFuture<>();
        ActorMessage msg = ActorMessage.getValue(response);
        
        tracer.traceMessage("MyActor-" + instanceId, "Sending GetValue");
        
        publisher.offer(msg, 1, TimeUnit.MILLISECONDS, (p, m) -> false);
        
        return response;
    }

    public void shutdown() {
        tracer.traceLifecycle("MyActor-" + instanceId, "Shutdown initiated");
        publisher.close();
        executor.shutdownNow();
    }
}
