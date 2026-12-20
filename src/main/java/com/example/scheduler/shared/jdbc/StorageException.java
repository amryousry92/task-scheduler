package com.example.scheduler.shared.jdbc;

import java.sql.SQLException;

/** A database error that is not a cancellation or deadline. Carries the SQLSTATE for callers that branch on it. */
public class StorageException extends RuntimeException {

    public static final String QUERY_CANCELED = "57014";       // statement_timeout or JDBC query timeout
    public static final String LOCK_NOT_AVAILABLE = "55P03";   // lock_timeout

    private final String sqlState;

    public StorageException(SQLException cause) {
        super(cause.getMessage(), cause);
        this.sqlState = cause.getSQLState();
    }

    public String sqlState() {
        return sqlState;
    }

    public boolean isTimeout() {
        return QUERY_CANCELED.equals(sqlState) || LOCK_NOT_AVAILABLE.equals(sqlState);
    }
}
