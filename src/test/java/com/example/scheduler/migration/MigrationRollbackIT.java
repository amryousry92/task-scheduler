package com.example.scheduler.migration;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.scheduler.execution.domain.AttemptOutcome;
import com.example.scheduler.job.domain.DeadReason;
import com.example.scheduler.job.domain.JobState;
import com.example.scheduler.support.PostgresTestSupport;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class MigrationRollbackIT {

    private final DataSource dataSource = PostgresTestSupport.dataSource();

    @AfterEach
    void restoreSchema() {
        PostgresTestSupport.migrate();
    }

    @Test
    void upDownUpLeavesTheSameSchema() throws Exception {
        List<String> before = schemaObjects();
        assertThat(before).contains(
                "table:jobs", "table:job_attempts", "table:dead_letter_entries",
                "index:jobs_claim_idx", "index:jobs_expired_lease_idx", "index:jobs_dead_letter_idx",
                "index:dead_letter_entries_queue_time_idx");

        assertThat(columns("jobs")).contains("trace_context");
        assertThat(before).contains("index:jobs_finished_idx");

        runScript("db/rollback/U3__finished_jobs_index.sql");
        assertThat(schemaObjects()).doesNotContain("index:jobs_finished_idx");

        runScript("db/rollback/U2__job_trace_context.sql");
        assertThat(columns("jobs")).doesNotContain("trace_context");
        runScript("db/rollback/U1__core_schema.sql");
        assertThat(schemaObjects()).isEmpty();
        assertThat(query("SELECT count(*) FROM flyway_schema_history WHERE version IN ('1', '2', '3')")).containsExactly("0");

        PostgresTestSupport.migrate();
        assertThat(schemaObjects()).isEqualTo(before);
    }

    @Test
    void checkConstraintsMatchJavaEnums() throws Exception {
        assertThat(constraint("jobs_state_check")).contains(quoted(JobState.values()));
        assertThat(constraint("jobs_dead_reason_check")).contains(quoted(DeadReason.values()));
        assertThat(constraint("dead_letter_entries_reason_check")).contains(quoted(DeadReason.values()));
        assertThat(constraint("job_attempts_outcome_check")).contains(quoted(AttemptOutcome.values()));
    }

    @Test
    void claimIndexIsPartialOnClaimableStates() throws Exception {
        String def = query("SELECT indexdef FROM pg_indexes WHERE indexname = 'jobs_claim_idx'").getFirst();
        assertThat(def).contains("(queue, priority DESC, run_at)").contains("'PENDING'").contains("'RETRYING'");
    }

    private List<String> columns(String table) throws SQLException {
        return query("SELECT column_name FROM information_schema.columns WHERE table_name = '" + table + "' ORDER BY 1");
    }

    private static String[] quoted(Enum<?>[] values) {
        return Arrays.stream(values).map(v -> "'" + v.name() + "'").toArray(String[]::new);
    }

    private String constraint(String name) throws SQLException {
        return query("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = '" + name + "'").getFirst();
    }

    private List<String> schemaObjects() throws SQLException {
        return query("""
                SELECT CASE c.relkind WHEN 'r' THEN 'table:' WHEN 'i' THEN 'index:' ELSE c.relkind::text || ':' END || c.relname
                  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = 'public' AND c.relkind IN ('r', 'i', 'S')
                   AND c.relname NOT LIKE 'flyway_schema_history%'
                 ORDER BY 1""");
    }

    private List<String> query(String sql) throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            List<String> rows = new ArrayList<>();
            while (rs.next()) {
                rows.add(rs.getString(1));
            }
            return rows;
        }
    }

    private void runScript(String resource) throws SQLException, IOException {
        String sql;
        try (InputStream in = getClass().getClassLoader().getResourceAsStream(resource)) {
            assertThat(in).as(resource).isNotNull();
            sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute(sql);
        }
    }
}
