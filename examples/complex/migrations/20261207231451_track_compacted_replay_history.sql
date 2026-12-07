CREATE TABLE compaction_deleted_history (
    aggregate_type TEXT NOT NULL PRIMARY KEY
);

CREATE TRIGGER record_compaction_deleted_history
AFTER DELETE ON events
BEGIN
    INSERT INTO compaction_deleted_history (aggregate_type) VALUES (OLD.aggregate_type)
    ON CONFLICT (aggregate_type) DO NOTHING;
END;
