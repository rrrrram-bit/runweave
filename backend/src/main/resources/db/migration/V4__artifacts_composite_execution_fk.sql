ALTER TABLE job_executions
    ADD CONSTRAINT uq_job_executions_job_id_id UNIQUE (job_id, id);

ALTER TABLE artifacts
    DROP CONSTRAINT IF EXISTS artifacts_execution_id_fkey;

ALTER TABLE artifacts
    ADD CONSTRAINT fk_artifacts_job_execution
    FOREIGN KEY (job_id, execution_id)
    REFERENCES job_executions(job_id, id)
    ON DELETE RESTRICT;
