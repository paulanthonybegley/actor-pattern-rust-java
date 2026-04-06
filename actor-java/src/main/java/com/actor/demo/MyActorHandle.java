package com.actor.demo;

import java.util.concurrent.*;

public class MyActorHandle {
    private final BlockingQueue<ActorMessage> sender;
    private final ExecutorService executor;
    private static final Tracer tracer = Tracer.INSTANCE;
    private static int instanceCount = 0;
    private final int instanceId;

    public MyActorHandle() {
        this.instanceId = ++instanceCount;
        BlockingQueue<ActorMessage> queue = new LinkedBlockingQueue<>(8);
        this.sender = queue;
        this.executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "MyActor-" + instanceId);
            t.setDaemon(true);
            return t;
        });
        tracer.traceLifecycle("MyActor-" + instanceId, "Created handle");
        this.executor.execute(new MyActor(queue, instanceId));
    }

    private void traceSend(ActorMessage msg) {
        tracer.traceChannel("MyActor-" + instanceId, "send", sender.size(), 8);
        tracer.traceMessage("MyActor-" + instanceId, "Sending " + msg.getClass().getSimpleName());
    }

    public CompletableFuture<Integer> getUniqueId() {
        CompletableFuture<Integer> response = new CompletableFuture<>();
        ActorMessage msg = new ActorMessage.GetUniqueId(response);
        traceSend(msg);
        sender.add(msg);
        return response;
    }

    public CompletableFuture<Integer> increment() {
        CompletableFuture<Integer> response = new CompletableFuture<>();
        ActorMessage msg = new ActorMessage.Increment(response);
        traceSend(msg);
        sender.add(msg);
        return response;
    }

    public CompletableFuture<Void> setValue(int value) {
        CompletableFuture<Void> response = new CompletableFuture<>();
        ActorMessage msg = new ActorMessage.SetValue(value, response);
        traceSend(msg);
        sender.add(msg);
        return response;
    }

    public CompletableFuture<Integer> getValue() {
        CompletableFuture<Integer> response = new CompletableFuture<>();
        ActorMessage msg = new ActorMessage.GetValue(response);
        traceSend(msg);
        sender.add(msg);
        return response;
    }

    public void shutdown() {
        tracer.traceLifecycle("MyActor-" + instanceId, "Shutdown initiated");
        sender.clear();
        executor.shutdownNow();
    }
}
