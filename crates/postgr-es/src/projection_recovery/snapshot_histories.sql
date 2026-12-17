-- Count only events the snapshot covers. Later events cannot compensate
-- for a missing predecessor when deciding whether replay is possible.
SELECT snapshot.aggregate_id, snapshot.last_sequence,
       (
           SELECT COUNT(*)
           FROM {events} event
           WHERE event.aggregate_type = snapshot.aggregate_type
             AND event.aggregate_id = snapshot.aggregate_id
             AND event.sequence BETWEEN 1 AND snapshot.last_sequence
       )
FROM {snapshots} snapshot
WHERE snapshot.aggregate_type = $1
  AND ($2::text IS NULL OR snapshot.aggregate_id = $2)
