-- Retain streams represented only by snapshots. The replay boundary is the
-- higher of the event head and snapshot coverage, even after compaction.
WITH history AS (
    SELECT aggregate_id, sequence, NULL AS snapshot_seq
    FROM {events}
    WHERE aggregate_type = $1

    UNION ALL

    SELECT aggregate_id, last_sequence, last_sequence
    FROM {snapshots}
    WHERE aggregate_type = $1 AND last_sequence > 0
),
heads AS (
    SELECT aggregate_id, MAX(sequence) AS max_seq, MAX(snapshot_seq) AS snapshot_seq
    FROM history
    GROUP BY aggregate_id
)
-- The recovery mode selects all streams or one bound ID, and determines
-- whether an up-to-date view can be skipped.
SELECT e.aggregate_id, v.version, v.payload::text, e.max_seq, e.snapshot_seq
FROM heads e
LEFT JOIN {table} v ON v.view_id = e.aggregate_id
WHERE {selection}
ORDER BY e.aggregate_id
