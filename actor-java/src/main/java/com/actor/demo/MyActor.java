package com.actor.demo;

import java.util.concurrent.*;

class MyActor implements Runnable {
    private final BlockingQueue<ActorMessage> receiver;
    private int nextId;
    private int value;

    MyActor(BlockingQueue<ActorMessage> receiver) {
        this.receiver = receiver;
        this.nextId = 0;
        this.value = 0;
    }

    void handleMessage(ActorMessage msg) {
        if (msg instanceof ActorMessage.GetUniqueId r) {
            nextId++;
            r.respondTo().complete(nextId);
        } else if (msg instanceof ActorMessage.Increment r) {
            value++;
            r.respondTo().complete(value);
        } else if (msg instanceof ActorMessage.SetValue r) {
            value = r.value();
            r.respondTo().complete(null);
        } else if (msg instanceof ActorMessage.GetValue r) {
            r.respondTo().complete(value);
        }
    }

    @Override
    public void run() {
        while (true) {
            try {
                ActorMessage msg = receiver.take();
                handleMessage(msg);
            } catch (InterruptedException e) {
                System.out.println("[Actor] Shutting down - all senders dropped");
                break;
            }
        }
    }
}
