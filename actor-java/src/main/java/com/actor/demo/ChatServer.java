package com.actor.demo;

import java.util.concurrent.*;
import java.util.List;
import java.util.ArrayList;

public class ChatServer implements Runnable {
    private final BlockingQueue<ChatMessage> receiver;
    private final List<BlockingQueue<ChatMessage>> clients = new ArrayList<>();

    public ChatServer(BlockingQueue<ChatMessage> receiver) {
        this.receiver = receiver;
    }

    public void shutdown() {
        receiver.add(new ChatMessage.Disconnect());
    }

    @Override
    public void run() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                ChatMessage msg = receiver.poll(100, TimeUnit.MILLISECONDS);
                if (msg == null) continue;
                
                if (msg instanceof ChatMessage.Connect c) {
                    System.out.println("[ChatServer] New client connected");
                    clients.add(c.handle().sender());
                } else if (msg instanceof ChatMessage.Broadcast b) {
                    String formatted = "[" + b.from() + "]: " + b.message();
                    System.out.println("[ChatServer] Broadcasting: " + formatted);
                } else if (msg instanceof ChatMessage.Disconnect) {
                    System.out.println("[ChatServer] Shutting down");
                    break;
                }
            } catch (InterruptedException e) {
                System.out.println("[ChatServer] Shutting down");
                break;
            }
        }
    }
}
