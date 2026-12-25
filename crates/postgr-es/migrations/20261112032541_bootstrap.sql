-- Authoritative append-only event log, ordered per (aggregate_type, aggregate_id) stream
-- and globally ordered across streams by (txid, id) below pg_snapshot_xmin.
CREATE TABLE events (
    id BIGINT GENERATED ALWAYS AS IDENTITY NOT NULL,
    txid xid8 NOT NULL DEFAULT pg_current_xact_id(),
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence > 0),
    event_type TEXT NOT NULL,
    event_version TEXT NOT NULL,
    payload JSONB NOT NULL,
    metadata JSONB NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id, sequence)
);

-- Supports lock-free global event scans ordered by (txid, id) below pg_snapshot_xmin.
CREATE INDEX events_global_order ON events (txid, id);

-- Latest folded aggregate snapshot per stream to avoid replaying from sequence 1.
CREATE TABLE snapshots (
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    last_sequence BIGINT NOT NULL CHECK (last_sequence >= 0),
    snapshot_version BIGINT NOT NULL DEFAULT 0 CHECK (snapshot_version >= 0),
    payload JSONB NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (aggregate_type, aggregate_id)
);

-- Rebuildable materialized view of the event-sourced job aggregate for worker polling and claims.
CREATE TABLE job_queue_projection (
    view_id TEXT NOT NULL PRIMARY KEY,
    version BIGINT NOT NULL CHECK (version > 0),
    payload JSONB NOT NULL,
    lease_until BIGINT,
    kind TEXT GENERATED ALWAYS AS (
        COALESCE(
            payload #>> '{Live,Pending,kind}',
            payload #>> '{Live,Claimed,kind}',
            payload #>> '{Live,Done,kind}',
            payload #>> '{Live,Dead,kind}'
        )
    ) STORED,
    status TEXT GENERATED ALWAYS AS (
        CASE
            WHEN payload #> '{Live,Pending}' IS NOT NULL THEN 'pending'
            WHEN payload #> '{Live,Claimed}' IS NOT NULL THEN 'claimed'
            WHEN payload #> '{Live,Done}' IS NOT NULL THEN 'done'
            WHEN payload #> '{Live,Dead}' IS NOT NULL THEN 'dead'
            ELSE NULL
        END
    ) STORED,
    run_at BIGINT GENERATED ALWAYS AS (
        COALESCE(
            (payload #>> '{Live,Pending,run_at}')::BIGINT,
            (payload #>> '{Live,Claimed,run_at}')::BIGINT
        )
    ) STORED
);

-- Supports polling pending jobs of a kind whose run_at timestamp is due.
CREATE INDEX job_queue_projection_runnable ON job_queue_projection (kind, status, run_at);

-- Supports reclaiming claimed jobs of a kind whose lease_until deadline has expired.
CREATE INDEX job_queue_projection_reclaim ON job_queue_projection (kind, status, lease_until);
