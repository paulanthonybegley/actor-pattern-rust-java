package com.actor.demo;

import java.io.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class Tracer {
    public enum Level { OFF, BASIC, VERBOSE }
    
    public enum Category { MESSAGES, CHANNELS, LIFECYCLE, TIMING, ERRORS }

    private static Tracer initInstance() {
        String traceLevel = System.getProperty("actor.trace", "VERBOSE");
        try {
            return new Tracer(Level.valueOf(traceLevel.toUpperCase()));
        } catch (IllegalArgumentException e) {
            System.err.println("Invalid trace level: " + traceLevel + ", using VERBOSE");
            return new Tracer(Level.VERBOSE);
        }
    }

    public static final Tracer INSTANCE = initInstance();

    private final Level level;
    private final PrintWriter fileWriter;
    private final DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private Tracer(Level level) {
        this.level = level;
        String logFile = System.getProperty("actor.logfile", "thread-actor-trace.log");
        PrintWriter writer = null;
        try {
            writer = new PrintWriter(new FileWriter(logFile, true));
        } catch (IOException e) {
            System.err.println("Could not open log file: " + logFile);
        }
        fileWriter = writer;
    }

    public Level getLevel() {
        return level;
    }

    public boolean isEnabled() {
        return level != Level.OFF;
    }

    public boolean isVerbose() {
        return level == Level.VERBOSE;
    }

    public void trace(Category category, String format, Object... args) {
        if (!isEnabled()) return;
        
        String timestamp = LocalDateTime.now().format(formatter);
        String thread = Thread.currentThread().getName();
        String message = String.format(format, args);
        String line = String.format("[%s][%s][%s] %s", timestamp, thread, category, message);

        System.out.println(line);
        if (fileWriter != null) {
            fileWriter.println(line);
            fileWriter.flush();
        }
    }

    public void traceMessage(String actorName, String action) {
        if (!isEnabled()) return;
        trace(Category.MESSAGES, "%s: %s", actorName, action);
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
