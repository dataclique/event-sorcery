CREATE TABLE compaction_archive_batches (
    batch_id TEXT NOT NULL PRIMARY KEY,
    aggregate_type TEXT NOT NULL,
    manifest BLOB NOT NULL,
    FOREIGN KEY (aggregate_type) REFERENCES archive_required_compaction (aggregate_type)
);

CREATE UNIQUE INDEX compaction_archive_one_pending
ON compaction_archive_batches (aggregate_type);
