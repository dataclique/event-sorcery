ALTER TABLE compaction_archive_batches
ADD COLUMN deleted_count INTEGER CHECK (deleted_count > 0);

ALTER TABLE compaction_archive_batches
ADD COLUMN abandoned INTEGER NOT NULL DEFAULT 0
CHECK (abandoned IN (0, 1) AND (abandoned = 0 OR deleted_count IS NULL));

DROP INDEX compaction_archive_one_pending;
CREATE UNIQUE INDEX compaction_archive_one_pending
ON compaction_archive_batches (aggregate_type)
WHERE deleted_count IS NULL AND abandoned = 0;

CREATE TABLE compaction_archive_replay_requirements (
    aggregate_type TEXT NOT NULL PRIMARY KEY,
    FOREIGN KEY (aggregate_type) REFERENCES archive_required_compaction (aggregate_type)
);
