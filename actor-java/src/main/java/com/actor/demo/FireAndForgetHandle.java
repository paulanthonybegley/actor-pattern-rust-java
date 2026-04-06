package com.actor.demo;

import java.util.concurrent.*;

public class FireAndForgetHandle implements Runnable {
    private final BlockingQueue<String> sender;
    private final ExecutorService executor;
    private static final Tracer tracer = Tracer.INSTANCE;
    private static int instanceCount = 0;
    private final int instanceId;

    public FireAndForgetHandle() {
        this.instanceId = ++instanceCount;
        BlockingQueue<String> queue = new LinkedBlockingQueue<>(100);
        this.sender = queue;
        this.executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "FireAndForget-" + instanceId);
            t.setDaemon(true);
            return t;
        });
        tracer.traceLifecycle("FireAndForget-" + instanceId, "Created");
        this.executor.execute(this);
    }

    public void send(String msg) {
        tracer.traceChannel("FireAndForget-" + instanceId, "send", sender.size(), 100);
        tracer.traceMessage("FireAndForget-" + instanceId, "send: " + msg);
        sender.add(msg);
    }

    public void signalShutdown() {
        tracer.traceLifecycle("FireAndForget-" + instanceId, "Shutdown signal");
        sender.add("__SHUTDOWN__");
    }

    @Override
    public void run() {
        String actorName = "FireAndForget-" + instanceId;
        tracer.traceLifecycle(actorName, "Started");
        
        while (true) {
            try {
                String msg = sender.take();
                long startNanos = System.nanoTime();
                
                if ("__SHUTDOWN__".equals(msg)) {
                    tracer.traceLifecycle(actorName, "Shutdown signal received");
                    break;
                }
                
                tracer.traceMessage(actorName, "Received: " + msg);
                Thread.sleep(100);
                tracer.traceTiming(actorName, "process", startNanos);
            } catch (InterruptedException e) {
                tracer.traceLifecycle(actorName, "Interrupted");
                break;
            }
        }
        
        tracer.traceLifecycle(actorName, "Stopped");
    }

    public void shutdown() {
        tracer.traceLifecycle("FireAndForget-" + instanceId, "Shutdown");
        executor.shutdownNow();
    }
}
