package com.example.scheduler.handler;

/**
 * Implemented by exceptions whose message may contain payload data. The engine stores
 * {@link #safeMessage()} instead of {@code getMessage()} (ADR-004).
 */
public interface SafeMessage {

    String safeMessage();
}
