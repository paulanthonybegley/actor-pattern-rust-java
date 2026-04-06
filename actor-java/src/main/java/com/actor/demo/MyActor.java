package com.actor.demo;

import java.util.concurrent.*;

class MyActor implements Runnable {
    private final BlockingQueue<ActorMessage> receiver;
    private final int instanceId;
    private static final Tracer tracer = Tracer.INSTANCE;
    private int nextId;
    private int value;

    MyActor(BlockingQueue<ActorMessage> receiver, int instanceId) {
        this.receiver = receiver;
        this.instanceId = instanceId;
        this.nextId = 0;
        this.value = 0;
    }

    void handleMessage(ActorMessage msg) {
        String actorName = "MyActor-" + instanceId;
        long startNanos = System.nanoTime();
        
        if (msg instanceof ActorMessage.GetUniqueId r) {
            nextId++;
            tracer.traceMessage(actorName, "GetUniqueId -> " + nextId);
            r.respondTo().complete(nextId);
        } else if (msg instanceof ActorMessage.Increment r) {
            value++;
            tracer.traceMessage(actorName, "Increment -> " + value);
            r.respondTo().complete(value);
        } else if (msg instanceof ActorMessage.SetValue r) {
            value = r.value();
            tracer.traceMessage(actorName, "SetValue -> " + value);
            r.respondTo().complete(null);
        } else if (msg instanceof ActorMessage.GetValue r) {
            tracer.traceMessage(actorName, "GetValue -> " + value);
            r.respondTo().complete(value);
        }
        
        tracer.traceTiming(actorName, "handleMessage", startNanos);
    }

    @Override
    public void run() {
        String actorName = "MyActor-" + instanceId;
        tracer.traceLifecycle(actorName, "Started");
        
        while (true) {
            try {
                ActorMessage msg = receiver.take();
                tracer.traceMessage(actorName, "Received " + msg.getClass().getSimpleName());
                handleMessage(msg);
            } catch (InterruptedException e) {
                tracer.traceLifecycle(actorName, "Interrupted - shutting down");
                break;
            }
        }
        
        tracer.traceLifecycle(actorName, "Stopped");
    }
}
