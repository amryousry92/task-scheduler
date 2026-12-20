-- Trace propagation headers (for example W3C traceparent/tracestate) captured at submit, so every
-- attempt can continue the submitter's trace. Kept out of the payload so idempotent resubmits
-- (compared by payload) are not affected by differing trace ids.
-- Rollback: db/rollback/U2__job_trace_context.sql
ALTER TABLE jobs ADD COLUMN trace_context jsonb;
