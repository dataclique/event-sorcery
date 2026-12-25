-- Align the job queue table name with the *_projection naming convention.
ALTER TABLE job_queue RENAME TO job_queue_projection;
