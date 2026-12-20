-- Reverts V1__core_schema.sql. Destroys all job data.
-- Flyway Community does not run undo scripts: apply by hand, then this also removes the history
-- row so Flyway re-applies V1 on the next migrate. Tested by MigrationRollbackIT.

DROP TABLE IF EXISTS dead_letter_entries;
DROP TABLE IF EXISTS job_attempts;
DROP TABLE IF EXISTS jobs;

DO $$
BEGIN
    IF to_regclass('flyway_schema_history') IS NOT NULL THEN
        DELETE FROM flyway_schema_history WHERE version = '1';
    END IF;
END
$$;
