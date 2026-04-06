package com.actor.demo;

import java.util.concurrent.*;

public class WriteHandle {
    private final BlockingQueue<String> sender;

    public WriteHandle(BlockingQueue<String> sender) {
        this.sender = sender;
    }

    public void write(String data) {
        sender.add(data);
    }
}
