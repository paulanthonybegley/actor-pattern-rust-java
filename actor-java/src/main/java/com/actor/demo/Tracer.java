package com.actor.demo;

import java.io.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

public class Tracer {
    public enum Level { OFF, BASIC, VERBOSE }

    public enum Category { MESSAGES, CHANNELS, LIFECYCLE, TIMING, ERRORS }

    public static final Tracer INSTANCE = new Tracer();

    private Level level = Level.VERBOSE;
    private final PrintWriter fileWriter;
    private final DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
    private final String threadId;

    private Tracer() {
        String traceLevel = System.getProperty("actor.trace", "VERBOSE");
        try {
            level = Level.valueOf(traceLevel.toUpperCase());
        } catch (IllegalArgumentException e) {
            System.err.println("Invalid trace level: " + traceLevel + ", using VERBOSE");
        }

        String logFile = System.getProperty("actor.logfile", "actor-trace.log");
        PrintWriter writer = null;
        try {
            writer = new PrintWriter(new FileWriter(logFile, true));
        } catch (IOException e) {
            System.err.println("Could not open log file: " + logFile);
        }
        fileWriter = writer;
        threadId = "main";
    }

    public Level getLevel() {
        return level;
    }

    public boolean isEnabled(Category category) {
        return level != Level.OFF;
    }

    public boolean isVerbose() {
        return level == Level.VERBOSE;
    }

    public void trace(Category category, String format, Object... args) {
        if (!isEnabled(category)) return;

        String timestamp = LocalDateTime.now().format(formatter);
        String thread = Thread.currentThread().getName();
        String categoryStr = category.name();
        String message = String.format(format, args);
        String line = String.format("[%s][%s][%s] %s", timestamp, thread, categoryStr, message);

        System.out.println(line);
        if (fileWriter != null) {
            fileWriter.println(line);
            fileWriter.flush();
        }
    }

    public void traceMessage(String actorName, String action, Object... details) {
        if (!isEnabled(Category.MESSAGES)) return;
        
        StringBuilder sb = new StringBuilder(actorName).append(": ").append(action);
        for (Object d : details) {
            sb.append(", ").append(d);
        }
        trace(Category.MESSAGES, sb.toString());
    }

    public void traceLifecycle(String actorName, String event) {
        trace(Category.LIFECYCLE, "%s: %s", actorName, event);
    }

    public void traceTiming(String actorName, String operation, long startNanos) {
        if (!isVerbose()) return;
        
        long elapsed = System.nanoTime() - startNanos;
        trace(Category.TIMING, "%s: %s took %.3fms", actorName, operation, elapsed / 1_000_000.0);
    }

    public void traceChannel(String actorName, String operation, int queueSize, int capacity) {
        if (!isVerbose()) return;
        
        trace(Category.CHANNELS, "%s: %s, queue=%d/%d", actorName, operation, queueSize, capacity);
        if (queueSize >= capacity * 0.8) {
            trace(Category.CHANNELS, "%s: WARNING - queue %d/%d (>=80%%)", actorName, queueSize, capacity);
        }
    }

    public void traceError(String actorName, String error, Exception e) {
        trace(Category.ERRORS, "%s: %s - %s", actorName, error, e.getMessage());
    }

    public void close() {
        if (fileWriter != null) {
            fileWriter.close();
        }
    }
}
