package com.actor.demo;

import java.util.concurrent.Flow.Publisher;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public class ChatMessage {
    public enum Type { CONNECT, BROADCAST, DISCONNECT }
    
    public final Type type;
    public final String from;
    public final String message;
    public final Object handle;
    
    private ChatMessage(Type type, String from, String message, Object handle) {
        this.type = type;
        this.from = from;
        this.message = message;
        this.handle = handle;
    }
    
    public static ChatMessage connect(ChatClientHandle handle) {
        return new ChatMessage(Type.CONNECT, null, null, handle);
    }
    
    public static ChatMessage broadcast(String from, String message) {
        return new ChatMessage(Type.BROADCAST, from, message, null);
    }
    
    public static ChatMessage disconnect() {
        return new ChatMessage(Type.DISCONNECT, null, null, null);
    }
}
