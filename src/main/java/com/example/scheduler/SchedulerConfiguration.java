package com.example.scheduler;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.execution.application.LeaseRepository;
import com.example.scheduler.execution.infrastructure.persistence.JdbcLeaseRepository;
import com.example.scheduler.handler.HandlerRegistry;
import com.example.scheduler.handler.JobHandler;
import com.example.scheduler.handler.demo.SleepHandler;
import com.example.scheduler.job.application.JobRepository;
import com.example.scheduler.job.application.JobSubmissionService;
import com.example.scheduler.job.domain.RetryPolicy;
import com.example.scheduler.job.infrastructure.persistence.JdbcJobRepository;
import com.example.scheduler.observability.JobTracing;
import com.example.scheduler.observability.QueueDepthSampler;
import com.example.scheduler.observability.SchedulerMetrics;
import com.example.scheduler.recovery.LeaseReaper;
import com.example.scheduler.recovery.ReaperProperties;
import com.example.scheduler.recovery.RetentionProperties;
import com.example.scheduler.recovery.RetentionService;
import com.example.scheduler.job.infrastructure.web.ApiKeyFilter;
import com.example.scheduler.shared.jdbc.Jdbc;
import com.example.scheduler.worker.WorkerPool;
import com.example.scheduler.worker.WorkerProperties;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({SchedulerProperties.class, WorkerProperties.class, ReaperProperties.class,
        RetentionProperties.class})
class SchedulerConfiguration {

    @Bean
    Jdbc jdbc(DataSource dataSource, SchedulerProperties properties) {
        return new Jdbc(dataSource, properties.storage().defaultQueryTimeout());
    }

    @Bean
    RetryPolicy retryPolicy(SchedulerProperties properties) {
        var retry = properties.retry();
        return new RetryPolicy(retry.maxAttempts(), retry.baseDelay(), retry.maxDelay());
    }

    @Bean
    JobRepository jobRepository(Jdbc jdbc, RetryPolicy retryPolicy) {
        return new JdbcJobRepository(jdbc, retryPolicy.defaultMaxAttempts());
    }

    @Bean
    LeaseRepository leaseRepository(Jdbc jdbc) {
        return new JdbcLeaseRepository(jdbc);
    }

    @Bean
    AttemptService attemptService(LeaseRepository leaseRepository, RetryPolicy retryPolicy) {
        return new AttemptService(leaseRepository, retryPolicy, new Random());
    }

    @Bean
    JobTracing jobTracing(ObjectProvider<OpenTelemetry> openTelemetry) {
        return new JobTracing(openTelemetry.getIfAvailable(OpenTelemetry::noop));
    }

    @Bean
    SchedulerMetrics schedulerMetrics(MeterRegistry registry) {
        return new SchedulerMetrics(registry);
    }

    @Bean
    JobSubmissionService jobSubmissionService(JobRepository jobRepository, JobTracing jobTracing) {
        return new JobSubmissionService(jobRepository, jobTracing);
    }

    @Bean
    @ConditionalOnProperty(name = "scheduler.metrics.queue-depth-enabled", havingValue = "true", matchIfMissing = true)
    QueueDepthSampler queueDepthSampler(JobRepository jobRepository, SchedulerMetrics metrics, SchedulerProperties properties) {
        return new QueueDepthSampler(jobRepository, metrics, properties.metrics().queueDepthInterval());
    }

    @Bean
    @ConditionalOnProperty(name = "scheduler.retention.enabled", havingValue = "true", matchIfMissing = true)
    RetentionService retentionService(JobRepository jobRepository, RetentionProperties properties, SchedulerMetrics metrics) {
        return new RetentionService(jobRepository, properties, metrics);
    }

    @Bean
    @ConditionalOnProperty(name = "scheduler.api.auth-enabled", havingValue = "true", matchIfMissing = true)
    FilterRegistrationBean<ApiKeyFilter> apiKeyFilter(SchedulerProperties properties) {
        var registration = new FilterRegistrationBean<>(new ApiKeyFilter(properties.api().key()));
        registration.addUrlPatterns("/jobs", "/jobs/*");
        return registration;
    }

    @Bean
    @ConditionalOnProperty(name = "scheduler.demo-handlers.enabled", havingValue = "true")
    SleepHandler sleepHandler() {
        return new SleepHandler();
    }

    @Bean
    HandlerRegistry handlerRegistry(ObjectProvider<JobHandler> handlers) {
        return new HandlerRegistry(handlers.orderedStream().toList());
    }

    @Bean
    @ConditionalOnProperty(name = "scheduler.worker.enabled", havingValue = "true", matchIfMissing = true)
    WorkerPool workerPool(AttemptService attemptService, HandlerRegistry handlerRegistry, WorkerProperties properties,
                          SchedulerMetrics metrics, JobTracing tracing,
                          @Value("${spring.lifecycle.timeout-per-shutdown-phase:30s}") Duration shutdownPhaseTimeout) {
        // Fail at startup rather than be killed mid-drain by the platform.
        if (properties.shutdownBudget().compareTo(shutdownPhaseTimeout) >= 0) {
            throw new IllegalStateException(("drain-timeout + cancel-grace + call-timeout (%s) must be shorter than "
                    + "spring.lifecycle.timeout-per-shutdown-phase (%s)").formatted(properties.shutdownBudget(), shutdownPhaseTimeout));
        }
        return new WorkerPool(attemptService, handlerRegistry, properties, workerId(properties.id()), metrics, tracing);
    }

    @Bean
    @ConditionalOnProperty(name = "scheduler.reaper.enabled", havingValue = "true", matchIfMissing = true)
    LeaseReaper leaseReaper(AttemptService attemptService, ReaperProperties properties, SchedulerMetrics metrics) {
        return new LeaseReaper(attemptService, properties, metrics);
    }

    static String workerId(String configured) {
        if (configured != null && !configured.isBlank()) {
            return configured;
        }
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            host = "unknown-host";
        }
        byte[] random = new byte[3];
        ThreadLocalRandom.current().nextBytes(random);
        return host + "-" + ProcessHandle.current().pid() + "-" + HexFormat.of().formatHex(random);
    }
}
