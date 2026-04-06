package com.actor.demo;

import java.util.concurrent.*;

public sealed interface ActorMessage permits 
    ActorMessage.GetUniqueId,
    ActorMessage.Increment,
    ActorMessage.SetValue,
    ActorMessage.GetValue {

    record GetUniqueId(CompletableFuture<Integer> respondTo) implements ActorMessage {}
    record Increment(CompletableFuture<Integer> respondTo) implements ActorMessage {}
    record SetValue(int value, CompletableFuture<Void> respondTo) implements ActorMessage {}
    record GetValue(CompletableFuture<Integer> respondTo) implements ActorMessage {}
}
