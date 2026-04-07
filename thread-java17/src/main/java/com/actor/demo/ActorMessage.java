package com.actor.demo;

import java.util.concurrent.CompletableFuture;

public class ActorMessage {
    public enum Type { GET_UNIQUE_ID, INCREMENT, SET_VALUE, GET_VALUE }
    
    public final Type type;
    public final CompletableFuture<Integer> respondTo;
    public final int value;
    
    private ActorMessage(Type type, CompletableFuture<Integer> respondTo, int value) {
        this.type = type;
        this.respondTo = respondTo;
        this.value = value;
    }
    
    public static ActorMessage getUniqueId(CompletableFuture<Integer> respondTo) {
        return new ActorMessage(Type.GET_UNIQUE_ID, respondTo, 0);
    }
    
    public static ActorMessage increment(CompletableFuture<Integer> respondTo) {
        return new ActorMessage(Type.INCREMENT, respondTo, 0);
    }
    
    public static ActorMessage setValue(int value) {
        return new ActorMessage(Type.SET_VALUE, null, value);
    }
    
    public static ActorMessage getValue(CompletableFuture<Integer> respondTo) {
        return new ActorMessage(Type.GET_VALUE, respondTo, 0);
    }
}
