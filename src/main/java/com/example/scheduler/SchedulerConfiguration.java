package com.example.scheduler;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.execution.application.LeaseRepository;
import com.example.scheduler.execution.infrastructure.persistence.JdbcLeaseRepository;
import com.example.scheduler.job.application.JobRepository;
import com.example.scheduler.job.domain.RetryPolicy;
import com.example.scheduler.job.infrastructure.persistence.JdbcJobRepository;
import com.example.scheduler.shared.jdbc.Jdbc;
import java.util.Random;
import javax.sql.DataSource;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(SchedulerProperties.class)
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
}
