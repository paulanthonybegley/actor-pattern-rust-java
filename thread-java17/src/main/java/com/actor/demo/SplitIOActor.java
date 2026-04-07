package com.actor.demo;

import java.util.concurrent.*;
import java.util.concurrent.Flow.Publisher;
import java.util.concurrent.Flow.Subscriber;
import java.util.concurrent.Flow.Subscription;
import java.util.concurrent.locks.StampedLock;

public class SplitIOActor {
    private final BlockingQueue<String> readBuffer = new LinkedBlockingQueue<>(100);
    private final BlockingQueue<String> writeBuffer = new LinkedBlockingQueue<>(100);
    private static final Tracer tracer = Tracer.INSTANCE;
    private volatile boolean running = true;

    public SplitIOActor(Publisher<String> readPublisher, Publisher<String> writePublisher) {
        readPublisher.subscribe(new Subscriber<String>() {
            private Subscription sub;
            @Override public void onSubscribe(Subscription s) { this.sub = s; s.request(1); }
            @Override public void onNext(String msg) { readBuffer.add(msg); sub.request(1); }
            @Override public void onError(Throwable t) {}
            @Override public void onComplete() {}
        });
        
        writePublisher.subscribe(new Subscriber<String>() {
            private Subscription sub;
            @Override public void onSubscribe(Subscription s) { this.sub = s; s.request(1); }
            @Override public void onNext(String msg) { writeBuffer.add(msg); sub.request(1); }
            @Override public void onError(Throwable t) {}
            @Override public void onComplete() {}
        });

        new Thread(() -> {
            while (running) {
                try {
                    String msg = readBuffer.poll(100, TimeUnit.MILLISECONDS);
                    if (msg != null) {
                        tracer.traceMessage("SplitIO", "Read: " + msg);
                    }
                } catch (InterruptedException e) {
                    break;
                }
            }
            tracer.traceLifecycle("SplitIO", "Read channel closed");
        }, "SplitIO-Reader").start();

        new Thread(() -> {
            while (running) {
                try {
                    String msg = writeBuffer.poll(100, TimeUnit.MILLISECONDS);
                    if (msg != null) {
                        tracer.traceMessage("SplitIO", "Write: " + msg);
                    }
                } catch (InterruptedException e) {
                    break;
                }
            }
            tracer.traceLifecycle("SplitIO", "Write channel closed");
        }, "SplitIO-Writer").start();
    }

    @SuppressWarnings("unchecked")
    public void write(String data) {
        writeBuffer.add(data);
    }

    public void stop() {
        running = false;
    }
}

class ReadHandle {
    private final Publisher<String> publisher;

    public ReadHandle(Publisher<String> publisher) {
        this.publisher = publisher;
    }

    public void read(String data) {
        if (publisher instanceof SubmissionPublisher<?>) {
            SubmissionPublisher<String> sp = (SubmissionPublisher<String>) publisher;
            sp.offer(data, 1, TimeUnit.MILLISECONDS, (p, m) -> false);
        }
    }
}

class WriteHandle {
    private final SplitIOActor actor;

    public WriteHandle(SplitIOActor actor) {
        this.actor = actor;
    }

    public void write(String data) {
        actor.write(data);
    }
}
