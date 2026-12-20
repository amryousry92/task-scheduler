-- Retention scan: WHERE state IN ('COMPLETED','CANCELLED') AND updated_at < cutoff ORDER BY updated_at.
-- Partial, so it only covers finished jobs (the rows the retention job deletes).
-- Rollback: db/rollback/U3__finished_jobs_index.sql
CREATE INDEX jobs_finished_idx ON jobs (updated_at) WHERE state IN ('COMPLETED', 'CANCELLED');
