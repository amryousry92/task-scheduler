package com.example.scheduler.support;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** One PostgreSQL container per test JVM, migrated with the production Flyway scripts. */
public final class PostgresTestSupport {

    public static final String IMAGE = "postgres:17-alpine";

    private static final PostgreSQLContainer CONTAINER = new PostgreSQLContainer(IMAGE);
    private static HikariDataSource dataSource;

    private PostgresTestSupport() {
    }

    public static synchronized DataSource dataSource() {
        if (dataSource == null) {
            CONTAINER.start();
            var config = new HikariConfig();
            config.setJdbcUrl(CONTAINER.getJdbcUrl());
            config.setUsername(CONTAINER.getUsername());
            config.setPassword(CONTAINER.getPassword());
            config.setMaximumPoolSize(20);
            config.setConnectionTimeout(5_000);
            config.addDataSourceProperty("options",
                    "-c statement_timeout=10000 -c lock_timeout=5000 -c idle_in_transaction_session_timeout=20000");
            dataSource = new HikariDataSource(config);
            migrate();
        }
        return dataSource;
    }

    public static PostgreSQLContainer container() {
        dataSource();
        return CONTAINER;
    }

    public static void migrate() {
        Flyway.configure().dataSource(dataSource).load().migrate();
    }

    public static void truncateAll() {
        execute("TRUNCATE dead_letter_entries, job_attempts, jobs");
    }

    public static void execute(String sql) {
        try (Connection c = dataSource().getConnection(); Statement s = c.createStatement()) {
            s.execute(sql);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
