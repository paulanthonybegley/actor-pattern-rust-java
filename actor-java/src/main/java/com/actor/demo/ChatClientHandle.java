package com.actor.demo;

import java.util.concurrent.*;

public class ChatClientHandle {
    private final BlockingQueue<ChatMessage> sender;

    public ChatClientHandle(BlockingQueue<ChatMessage> sender) {
        this.sender = sender;
    }

    public BlockingQueue<ChatMessage> sender() {
        return sender;
    }

    public CompletableFuture<Void> sendMessage(String from, String message) {
        CompletableFuture<Void> response = new CompletableFuture<>();
        sender.add(new ChatMessage.Broadcast(from, message));
        return response;
    }

    public CompletableFuture<Void> disconnect() {
        CompletableFuture<Void> response = new CompletableFuture<>();
        sender.add(new ChatMessage.Disconnect());
        return response;
    }
}
