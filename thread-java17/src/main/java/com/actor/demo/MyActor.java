package com.actor.demo;

import java.util.concurrent.Flow.Subscriber;
import java.util.concurrent.Flow.Subscription;
import java.util.concurrent.locks.StampedLock;

class MyActor implements Subscriber<ActorMessage> {
    private final StampedLock lock = new StampedLock();
    private Subscription subscription;
    private int nextId = 0;
    private int value = 0;
    private static final Tracer tracer = Tracer.INSTANCE;
    private final int instanceId;
    private static int instanceCount = 0;

    MyActor(int instanceId) {
        this.instanceId = instanceId;
    }

    @Override
    public void onSubscribe(Subscription subscription) {
        this.subscription = subscription;
        tracer.traceLifecycle("MyActor-" + instanceId, "Subscribed to channel");
        subscription.request(1);
    }

    @Override
    public void onNext(ActorMessage msg) {
        long startNanos = System.nanoTime();
        String actorName = "MyActor-" + instanceId;
        
        long stamp = lock.writeLock();
        try {
            if (msg.type == ActorMessage.Type.GET_UNIQUE_ID) {
                nextId++;
                tracer.traceMessage(actorName, "GetUniqueId -> " + nextId);
                msg.respondTo.complete(nextId);
            } else if (msg.type == ActorMessage.Type.INCREMENT) {
                value++;
                tracer.traceMessage(actorName, "Increment -> " + value);
                msg.respondTo.complete(value);
            } else if (msg.type == ActorMessage.Type.SET_VALUE) {
                value = msg.value;
                tracer.traceMessage(actorName, "SetValue -> " + value);
                if (msg.respondTo != null) {
                    msg.respondTo.complete(null);
                }
            } else if (msg.type == ActorMessage.Type.GET_VALUE) {
                tracer.traceMessage(actorName, "GetValue -> " + value);
                msg.respondTo.complete(value);
            }
        } finally {
            lock.unlockWrite(stamp);
        }
        
        tracer.traceTiming(actorName, "handleMessage", startNanos);
        subscription.request(1);
    }

    @Override
    public void onError(Throwable throwable) {
        tracer.traceError("MyActor-" + instanceId, "Error", new Exception(throwable.toString()));
    }

    @Override
    public void onComplete() {
        tracer.traceLifecycle("MyActor-" + instanceId, "Completed");
    }
}
