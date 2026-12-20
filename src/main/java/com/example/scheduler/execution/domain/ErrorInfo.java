package com.example.scheduler.execution.domain;

import com.example.scheduler.handler.SafeMessage;

/**
 * Structured error stored with an attempt (ADR-004). Values are truncated, never rejected, so
 * recording a failure can never block the state change.
 */
public record ErrorInfo(String type, String message, String detail) {

    public static final int MAX_TYPE = 256;
    public static final int MAX_MESSAGE = 2_048;
    public static final int MAX_DETAIL = 16_384;

    public ErrorInfo {
        type = truncate(type, MAX_TYPE);
        message = truncate(message, MAX_MESSAGE);
        detail = truncate(detail, MAX_DETAIL);
    }

    public static ErrorInfo of(String type, String message) {
        return new ErrorInfo(type, message, null);
    }

    /** Uses the root cause for type and message; the stack trace starts with the root cause. */
    public static ErrorInfo from(Throwable error) {
        Throwable root = rootCause(error);
        String detail = stackTrace(root);
        if (root != error) {
            detail = detail + "Wrapped by: " + error.getClass().getName() + "\n";
        }
        return new ErrorInfo(root.getClass().getName(), messageOf(root), detail);
    }

    private static String messageOf(Throwable error) {
        return error instanceof SafeMessage safe ? safe.safeMessage() : error.getMessage();
    }

    private static Throwable rootCause(Throwable error) {
        Throwable current = error;
        for (int depth = 0; current.getCause() != null && current.getCause() != current && depth < 50; depth++) {
            current = current.getCause();
        }
        return current;
    }

    // Built by hand: printStackTrace() would include getMessage() and bypass SafeMessage.
    private static String stackTrace(Throwable error) {
        var out = new StringBuilder(error.getClass().getName());
        String message = messageOf(error);
        if (message != null) {
            out.append(": ").append(message);
        }
        out.append('\n');
        for (StackTraceElement frame : error.getStackTrace()) {
            out.append("\tat ").append(frame).append('\n');
            if (out.length() > MAX_DETAIL) {
                break;
            }
        }
        return out.toString();
    }

    private static String truncate(String value, int max) {
        if (value == null || value.length() <= max) {
            return value;
        }
        return value.substring(0, max - 3) + "...";
    }
}
