package com.example.scheduler.job.domain;

import java.util.UUID;

/** @param created false when the idempotency key already existed with the same payload */
public record SubmitResult(UUID jobId, boolean created) {
}
