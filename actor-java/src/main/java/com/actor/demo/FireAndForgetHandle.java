package com.actor.demo;

import java.util.concurrent.*;

public class FireAndForgetHandle implements Runnable {
    private final BlockingQueue<String> sender;
    private final ExecutorService executor;

    public FireAndForgetHandle() {
        BlockingQueue<String> queue = new LinkedBlockingQueue<>(100);
        this.sender = queue;
        this.executor = Executors.newSingleThreadExecutor();
        this.executor.execute(this);
    }

    public void send(String msg) {
        sender.add(msg);
    }

    public void signalShutdown() {
        sender.add("__SHUTDOWN__");
    }

    @Override
    public void run() {
        while (true) {
            try {
                String msg = sender.take();
                if ("__SHUTDOWN__".equals(msg)) {
                    System.out.println("[FireAndForget] Channel closed, shutting down");
                    break;
                }
                System.out.println("[FireAndForget] Received: " + msg);
                Thread.sleep(100);
            } catch (InterruptedException e) {
                System.out.println("[FireAndForget] Channel closed, shutting down");
                break;
            }
        }
    }

    public void shutdown() {
        executor.shutdownNow();
    }
}
