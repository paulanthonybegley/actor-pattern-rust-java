package com.actor.demo;

import java.util.concurrent.*;
import java.util.List;
import java.util.ArrayList;

public class ChatServer implements Runnable {
    private final BlockingQueue<ChatMessage> receiver;
    private final List<BlockingQueue<ChatMessage>> clients = new ArrayList<>();
    private static final Tracer tracer = Tracer.INSTANCE;

    public ChatServer(BlockingQueue<ChatMessage> receiver) {
        this.receiver = receiver;
    }

    public void shutdown() {
        tracer.traceLifecycle("ChatServer", "Shutdown requested");
        receiver.add(new ChatMessage.Disconnect());
    }

    @Override
    public void run() {
        tracer.traceLifecycle("ChatServer", "Started");
        
        while (!Thread.currentThread().isInterrupted()) {
            try {
                ChatMessage msg = receiver.poll(100, TimeUnit.MILLISECONDS);
                if (msg == null) continue;
                
                long startNanos = System.nanoTime();
                
                if (msg instanceof ChatMessage.Connect c) {
                    tracer.traceLifecycle("ChatServer", "Client connected, total clients: " + (clients.size() + 1));
                    clients.add(c.handle().sender());
                } else if (msg instanceof ChatMessage.Broadcast b) {
                    String formatted = "[" + b.from() + "]: " + b.message();
                    tracer.traceMessage("ChatServer", "Broadcast: " + formatted);
                } else if (msg instanceof ChatMessage.Disconnect) {
                    tracer.traceLifecycle("ChatServer", "Received disconnect");
                    break;
                }
                
                tracer.traceTiming("ChatServer", "process message", startNanos);
            } catch (InterruptedException e) {
                tracer.traceLifecycle("ChatServer", "Interrupted");
                break;
            }
        }
        
        tracer.traceLifecycle("ChatServer", "Stopped");
    }
}
