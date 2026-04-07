package com.actor.demo;

import java.util.concurrent.Flow.Subscriber;
import java.util.concurrent.Flow.Subscription;

class FireAndForgetActor implements Subscriber<String> {
    private Subscription subscription;
    private static final Tracer tracer = Tracer.INSTANCE;
    private static int instanceCount = 0;
    private final int instanceId;

    FireAndForgetActor() {
        this.instanceId = ++instanceCount;
    }

    @Override
    public void onSubscribe(Subscription subscription) {
        this.subscription = subscription;
        tracer.traceLifecycle("FireAndForget-" + instanceId, "Subscribed");
        subscription.request(1);
    }

    @Override
    public void onNext(String msg) {
        long startNanos = System.nanoTime();
        
        if ("__SHUTDOWN__".equals(msg)) {
            tracer.traceLifecycle("FireAndForget-" + instanceId, "Shutdown signal received");
            subscription.cancel();
            return;
        }
        
        tracer.traceMessage("FireAndForget-" + instanceId, "Received: " + msg);
        
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        tracer.traceTiming("FireAndForget-" + instanceId, "process", startNanos);
        subscription.request(1);
    }

    @Override
    public void onError(Throwable throwable) {
        tracer.traceError("FireAndForget-" + instanceId, "Error", new Exception(throwable.toString()));
    }

    @Override
    public void onComplete() {
        tracer.traceLifecycle("FireAndForget-" + instanceId, "Completed");
    }
}
