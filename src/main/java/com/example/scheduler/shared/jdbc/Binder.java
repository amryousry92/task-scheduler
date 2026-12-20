package com.example.scheduler.shared.jdbc;

import java.sql.PreparedStatement;
import java.sql.SQLException;

/** Sets the parameters of a prepared statement. */
@FunctionalInterface
public interface Binder {

    Binder NONE = ps -> { };

    void bind(PreparedStatement ps) throws SQLException;
}
