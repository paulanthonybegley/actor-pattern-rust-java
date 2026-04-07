package com.actor.demo;

import java.util.concurrent.Flow.Publisher;
import java.util.concurrent.Flow.Subscriber;
import java.util.concurrent.Flow.Subscription;
import java.util.ArrayList;
import java.util.List;

class ChatServerActor implements Subscriber<ChatMessage> {
    private Subscription subscription;
    private final List<Publisher<ChatMessage>> clients = new ArrayList<>();
    private static final Tracer tracer = Tracer.INSTANCE;

    @Override
    public void onSubscribe(Subscription subscription) {
        this.subscription = subscription;
        tracer.traceLifecycle("ChatServer", "Subscribed");
        subscription.request(1);
    }

    @Override
    public void onNext(ChatMessage msg) {
        long startNanos = System.nanoTime();
        
        if (msg.type == ChatMessage.Type.CONNECT) {
            tracer.traceLifecycle("ChatServer", "Client connected");
            clients.add(((ChatClientHandle) msg.handle).publisher());
        } else if (msg.type == ChatMessage.Type.BROADCAST) {
            String formatted = "[" + msg.from + "]: " + msg.message;
            tracer.traceMessage("ChatServer", "Broadcast: " + formatted);
        } else if (msg.type == ChatMessage.Type.DISCONNECT) {
            tracer.traceLifecycle("ChatServer", "Shutdown");
            subscription.cancel();
        }
        
        tracer.traceTiming("ChatServer", "process", startNanos);
        subscription.request(1);
    }

    @Override
    public void onError(Throwable throwable) {
        tracer.traceError("ChatServer", "Error", new Exception(throwable.toString()));
    }

    @Override
    public void onComplete() {
        tracer.traceLifecycle("ChatServer", "Completed");
    }
}
