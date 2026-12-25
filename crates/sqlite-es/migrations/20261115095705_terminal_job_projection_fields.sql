-- Terminal states carry their kind in an object payload. Virtual generated
-- columns allow replacing the expressions without recreating caller sidecars.
-- The polling indexes still store the computed lookup keys.
-- Drop the runnable index so the kind and status generated columns can be replaced.
DROP INDEX job_queue_runnable;

-- Drop the reclaim index so the kind and status generated columns can be replaced.
DROP INDEX job_queue_reclaim;

-- Remove the old STORED kind column that omitted terminal Done/Dead variants.
ALTER TABLE job_queue_projection DROP COLUMN kind;

-- Remove the old STORED status column that omitted the object-form Done variant.
ALTER TABLE job_queue_projection DROP COLUMN status;

-- Re-add kind as a VIRTUAL generated column covering Pending, Claimed, Done, and Dead states.
ALTER TABLE job_queue_projection ADD COLUMN kind TEXT GENERATED ALWAYS AS (
    COALESCE(
        json_extract(payload, '$.Live.Pending.kind'),
        json_extract(payload, '$.Live.Claimed.kind'),
        json_extract(payload, '$.Live.Done.kind'),
        json_extract(payload, '$.Live.Dead.kind')
    )
) VIRTUAL;

-- Re-add status as a VIRTUAL generated column recognizing both unit and object Done payloads.
ALTER TABLE job_queue_projection ADD COLUMN status TEXT GENERATED ALWAYS AS (
    CASE
        WHEN json_type(payload, '$.Live.Pending') IS NOT NULL THEN 'pending'
        WHEN json_type(payload, '$.Live.Claimed') IS NOT NULL THEN 'claimed'
        WHEN json_type(payload, '$.Live.Done') IS NOT NULL THEN 'done'
        WHEN json_extract(payload, '$.Live') = 'Done' THEN 'done'
        WHEN json_type(payload, '$.Live.Dead') IS NOT NULL THEN 'dead'
        ELSE NULL
    END
) VIRTUAL;

-- Recreate the pending-and-due poll index over the updated generated columns.
CREATE INDEX job_queue_runnable ON job_queue_projection (kind, status, run_at);

-- Recreate the expired-lease reclaim index over the updated generated columns.
CREATE INDEX job_queue_reclaim ON job_queue_projection (kind, status, lease_until);
