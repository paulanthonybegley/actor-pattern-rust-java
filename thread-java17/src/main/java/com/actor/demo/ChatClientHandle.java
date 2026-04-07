package com.actor.demo;

import java.util.concurrent.Flow.Publisher;
import java.util.concurrent.SubmissionPublisher;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public class ChatClientHandle {
    private final Publisher<ChatMessage> publisher;

    public ChatClientHandle(Publisher<ChatMessage> publisher) {
        this.publisher = publisher;
    }

    public Publisher<ChatMessage> publisher() {
        return publisher;
    }

    @SuppressWarnings("unchecked")
    public CompletableFuture<Void> sendMessage(String from, String message) {
        CompletableFuture<Void> response = new CompletableFuture<>();
        SubmissionPublisher<ChatMessage> sp = (SubmissionPublisher<ChatMessage>) publisher;
        sp.offer(ChatMessage.broadcast(from, message), 1, TimeUnit.MILLISECONDS, (p, m) -> false);
        return response;
    }
}
