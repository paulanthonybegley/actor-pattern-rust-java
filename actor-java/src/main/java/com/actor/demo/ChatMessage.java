package com.actor.demo;

import java.util.concurrent.*;

public sealed interface ChatMessage permits 
    ChatMessage.Connect, 
    ChatMessage.Broadcast, 
    ChatMessage.Disconnect {

    record Connect(ChatClientHandle handle) implements ChatMessage {}
    record Broadcast(String from, String message) implements ChatMessage {}
    record Disconnect() implements ChatMessage {}
}
