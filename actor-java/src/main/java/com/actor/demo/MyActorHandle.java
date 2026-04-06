package com.actor.demo;

import java.util.concurrent.*;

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
