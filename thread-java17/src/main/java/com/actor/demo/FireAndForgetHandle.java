package com.actor.demo;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.SubmissionPublisher;
import java.util.concurrent.TimeUnit;

public class FireAndForgetHandle {
    private final SubmissionPublisher<String> publisher;
    private final ExecutorService executor;
    private static final Tracer tracer = Tracer.INSTANCE;
    private static int instanceCount = 0;
    private final int instanceId;

    public FireAndForgetHandle() {
        this.instanceId = ++instanceCount;
        
        this.executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "FireAndForget-" + instanceId);
            t.setDaemon(true);
            return t;
        });
        
        this.publisher = new SubmissionPublisher<>(executor, 100);
        
        tracer.traceLifecycle("FireAndForget-" + instanceId, "Created");
        
        publisher.subscribe(new FireAndForgetActor());
    }

    public void send(String msg) {
        tracer.traceMessage("FireAndForget-" + instanceId, "send: " + msg);
        
        publisher.offer(msg, 1, TimeUnit.MILLISECONDS, (p, m) -> {
            tracer.traceError("FireAndForget-" + instanceId, "Full queue", new Exception("Dropped"));
            return false;
        });
    }

    public void signalShutdown() {
        tracer.traceLifecycle("FireAndForget-" + instanceId, "Shutdown signal");
        
        publisher.offer("__SHUTDOWN__", 1, TimeUnit.MILLISECONDS, (p, m) -> false);
    }

    public void shutdown() {
        publisher.close();
        executor.shutdownNow();
    }
}
