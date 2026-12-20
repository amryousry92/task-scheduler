-- Reverts V3__finished_jobs_index.sql. Apply before U2. Tested by MigrationRollbackIT.
DROP INDEX IF EXISTS jobs_finished_idx;

DO $$
BEGIN
    IF to_regclass('flyway_schema_history') IS NOT NULL THEN
        DELETE FROM flyway_schema_history WHERE version = '3';
    END IF;
END
$$;
