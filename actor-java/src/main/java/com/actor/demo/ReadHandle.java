package com.actor.demo;

import java.util.concurrent.*;

public class ReadHandle {
    private final BlockingQueue<String> sender;

    public ReadHandle(BlockingQueue<String> sender) {
        this.sender = sender;
    }

    public void read(String data) {
        sender.add(data);
    }
}
