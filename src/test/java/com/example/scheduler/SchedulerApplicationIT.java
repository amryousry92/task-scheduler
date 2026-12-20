package com.example.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.job.application.JobRepository;
import com.example.scheduler.job.domain.JobState;
import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.recovery.LeaseReaper;
import com.example.scheduler.shared.OpContext;
import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.worker.WorkerPool;
import com.zaxxer.hikari.HikariDataSource;
import java.time.Duration;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** Wiring check: the real Spring context, pool settings and Flyway against PostgreSQL. */
@SpringBootTest
// Closed after the class so its worker pool and reaper don't touch other test classes' rows.
@DirtiesContext
class SchedulerApplicationIT {

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        var container = PostgresTestSupport.container();
        registry.add("spring.datasource.url", container::getJdbcUrl);
        registry.add("spring.datasource.username", container::getUsername);
        registry.add("spring.datasource.password", container::getPassword);
    }

    @Autowired
    DataSource dataSource;

    @Autowired
    JobRepository jobRepository;

    @Autowired
    AttemptService attemptService;

    @Autowired
    WorkerPool workerPool;

    @Autowired
    LeaseReaper leaseReaper;

    @Test
    void workerPoolAndReaperAreRunning() {
        assertThat(workerPool.isRunning()).isTrue();
        assertThat(leaseReaper.isRunning()).isTrue();
        assertThat(workerPool.workerId()).isNotBlank();
    }

    @Test
    void poolIsFixedSizeAndFailsFast() {
        var pool = (HikariDataSource) dataSource;
        assertThat(pool.getMaximumPoolSize()).isEqualTo(10);
        assertThat(pool.getMinimumIdle()).isEqualTo(10);
        assertThat(pool.getConnectionTimeout()).isEqualTo(2_000);
        assertThat(pool.getDataSourceProperties().getProperty("options")).contains("statement_timeout=5000");
    }

    @Test
    void submitClaimCompleteThroughTheContext() {
        PostgresTestSupport.truncateAll();
        var ctx = OpContext.background();
        var id = jobRepository.submit(ctx, new NewJob("wiring", "t", 0, "{}", "k", null, null)).jobId();

        var leased = attemptService.claim(ctx, "wiring", "w", 1, Duration.ofSeconds(30));
        assertThat(attemptService.complete(ctx, leased.getFirst().lease())).isTrue();

        var job = jobRepository.findById(ctx, id).orElseThrow();
        assertThat(job.state()).isEqualTo(JobState.COMPLETED);
        assertThat(job.maxAttempts()).isEqualTo(5);
    }
}
