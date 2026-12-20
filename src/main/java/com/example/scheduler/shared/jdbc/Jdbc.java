package com.example.scheduler.shared.jdbc;

import com.example.scheduler.shared.OpContext;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import javax.sql.DataSource;

/**
 * Thin layer over plain JDBC: SQL stays exactly as written. Every statement gets a query timeout
 * from the {@link OpContext} deadline (capped by {@code defaultTimeout}), and cancelling the
 * context cancels the running statement on the server.
 *
 * <p>Getting a connection is bounded by the pool's {@code connection-timeout} and cannot be
 * cancelled mid-wait; the context is checked before and after.
 */
public final class Jdbc {

    private final DataSource dataSource;
    private final Duration defaultTimeout;

    public Jdbc(DataSource dataSource, Duration defaultTimeout) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        if (defaultTimeout.isNegative() || defaultTimeout.isZero()) {
            throw new IllegalArgumentException("defaultTimeout must be positive");
        }
        this.defaultTimeout = defaultTimeout;
    }

    /** Runs {@code work} in one transaction. Commits only if the work succeeds and the context is still live. */
    public <T> T inTransaction(OpContext ctx, SqlFunction<Connection, T> work) {
        ctx.throwIfDone();
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                T result = work.apply(connection);
                ctx.throwIfDone();
                connection.commit();
                return result;
            } catch (Throwable e) {
                rollbackQuietly(connection, e);
                throw e;
            }
        } catch (SQLException e) {
            throw translate(ctx, e);
        }
    }

    /** Runs {@code work} on an auto-commit connection: each statement is its own transaction. */
    public <T> T withConnection(OpContext ctx, SqlFunction<Connection, T> work) {
        ctx.throwIfDone();
        try (Connection connection = dataSource.getConnection()) {
            return work.apply(connection);
        } catch (SQLException e) {
            throw translate(ctx, e);
        }
    }

    public <T> List<T> query(OpContext ctx, Connection connection, String sql, Binder binder,
                             SqlFunction<ResultSet, T> rowMapper) throws SQLException {
        return execute(ctx, connection, sql, binder, ps -> {
            try (ResultSet rs = ps.executeQuery()) {
                List<T> rows = new ArrayList<>();
                while (rs.next()) {
                    rows.add(rowMapper.apply(rs));
                }
                return rows;
            }
        });
    }

    public int update(OpContext ctx, Connection connection, String sql, Binder binder) throws SQLException {
        return execute(ctx, connection, sql, binder, PreparedStatement::executeUpdate);
    }

    /** Convenience: one query on its own auto-commit connection. */
    public <T> List<T> query(OpContext ctx, String sql, Binder binder, SqlFunction<ResultSet, T> rowMapper) {
        return withConnection(ctx, c -> query(ctx, c, sql, binder, rowMapper));
    }

    private <R> R execute(OpContext ctx, Connection connection, String sql, Binder binder,
                          SqlFunction<PreparedStatement, R> action) throws SQLException {
        ctx.throwIfDone();
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setQueryTimeout(timeoutSeconds(ctx));
            binder.bind(ps);
            try (var ignored = ctx.onCancel(() -> cancelQuietly(ps))) {
                return action.apply(ps);
            }
        }
    }

    // JDBC timeouts are whole seconds; the OpContext timer cancels at the exact deadline anyway.
    private int timeoutSeconds(OpContext ctx) {
        Duration timeout = ctx.remaining()
                .map(r -> r.compareTo(defaultTimeout) < 0 ? r : defaultTimeout)
                .orElse(defaultTimeout);
        long seconds = (timeout.toMillis() + 999) / 1000;
        return (int) Math.max(1, Math.min(seconds, Integer.MAX_VALUE));
    }

    private static RuntimeException translate(OpContext ctx, SQLException e) {
        if (ctx.isDone()) {
            return ctx.doneException(e);
        }
        return new StorageException(e);
    }

    private static void cancelQuietly(PreparedStatement ps) {
        try {
            ps.cancel();
        } catch (SQLException ignored) {
            // statement already finished or closed
        }
    }

    private static void rollbackQuietly(Connection connection, Throwable original) {
        try {
            connection.rollback();
        } catch (SQLException rollbackFailure) {
            original.addSuppressed(rollbackFailure);
        }
    }
}
