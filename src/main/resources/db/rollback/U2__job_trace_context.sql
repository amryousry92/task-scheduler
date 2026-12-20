-- Reverts V2__job_trace_context.sql. Apply before U1. Tested by MigrationRollbackIT.
ALTER TABLE IF EXISTS jobs DROP COLUMN IF EXISTS trace_context;

DO $$
BEGIN
    IF to_regclass('flyway_schema_history') IS NOT NULL THEN
        DELETE FROM flyway_schema_history WHERE version = '2';
    END IF;
END
$$;
