-- The upper bound is the caller's captured head, not the latest position.
-- Return the predecessor so the reader can verify continuity across pages.
SELECT position, predecessor, aggregate_type, aggregate_id, sequence
FROM public.committed_events
WHERE generation = $1::text::uuid
  AND position > $2
  AND position <= $3
ORDER BY position
LIMIT $4
