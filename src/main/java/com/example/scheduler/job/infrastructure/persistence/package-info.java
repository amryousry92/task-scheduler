/**
 * JDBC adapter for JobRepository. Idempotent insert (ON CONFLICT on queue + idempotency_key).
 */
package com.example.scheduler.job.infrastructure.persistence;
