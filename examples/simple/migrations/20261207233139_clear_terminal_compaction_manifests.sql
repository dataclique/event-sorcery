UPDATE compaction_archive_batches
SET manifest = X''
WHERE deleted_count IS NOT NULL OR abandoned = 1;
