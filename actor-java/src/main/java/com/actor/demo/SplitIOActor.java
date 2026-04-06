package com.actor.demo;

import java.util.concurrent.*;

public class SplitIOActor implements Runnable {
    private final BlockingQueue<String> readChannel;
    private final BlockingQueue<String> writeChannel;

    public SplitIOActor(BlockingQueue<String> readChannel, BlockingQueue<String> writeChannel) {
        this.readChannel = readChannel;
        this.writeChannel = writeChannel;
    }

    @Override
    public void run() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                String msg = readChannel.poll(1, TimeUnit.MILLISECONDS);
                if (msg != null) {
                    System.out.println("[SplitIO] Read task: " + msg);
                }
                String writeMsg = writeChannel.poll(1, TimeUnit.MILLISECONDS);
                if (writeMsg != null) {
                    System.out.println("[SplitIO] Write task: " + writeMsg);
                }
                if (readChannel.isEmpty() && writeChannel.isEmpty()) {
                    Thread.sleep(10);
                }
            } catch (InterruptedException e) {
                break;
            }
        }
        System.out.println("[SplitIO] Both channels closed, shutting down");
    }
}
