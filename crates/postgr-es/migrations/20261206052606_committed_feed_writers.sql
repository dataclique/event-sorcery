-- Only provisioned writers may execute these owner-privileged routines.
-- Revoke PostgreSQL's default PUBLIC access in the same transaction as creation.
-- Qualify storage names so the caller's search path cannot redirect a write.
CREATE FUNCTION public.lock_committed_feed() RETURNS uuid
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    active_generation uuid;
BEGIN
    -- Take locks in activation order. Hold them until commit so a later
    -- position cannot become visible while an earlier writer is still pending.
    SELECT generation INTO active_generation
    FROM public.committed_feed_lifecycle
    WHERE singleton
    FOR UPDATE;

    IF active_generation IS NOT NULL THEN
        PERFORM singleton
        FROM public.committed_feed_anchor
        WHERE singleton
        FOR UPDATE;
    END IF;

    RETURN active_generation;
END;
$$;

REVOKE ALL ON FUNCTION public.lock_committed_feed() FROM PUBLIC;

CREATE FUNCTION public.append_committed_event(
    stream_type text,
    stream_id text,
    stream_sequence bigint,
    envelope_type text,
    envelope_version text,
    envelope_payload jsonb,
    envelope_metadata jsonb
) RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    active_generation uuid;
    previous_position bigint;
    next_position bigint;
BEGIN
    active_generation := public.lock_committed_feed();
    IF active_generation IS NULL THEN
        RAISE EXCEPTION 'committed feed is not active' USING ERRCODE = '55000';
    END IF;

    SELECT position INTO STRICT previous_position
    FROM public.committed_feed_anchor
    WHERE singleton AND generation = active_generation;
    next_position := COALESCE(previous_position, 0) + 1;

    INSERT INTO public.events (
        aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata
    ) VALUES (
        stream_type, stream_id, stream_sequence, envelope_type,
        envelope_version, envelope_payload, envelope_metadata
    );

    -- Let the primary key report duplicates. A lower, unused sequence is
    -- also invalid, but gaps in the stream are legal.
    IF EXISTS (
        SELECT FROM public.events
        WHERE aggregate_type = stream_type
          AND aggregate_id = stream_id
          AND sequence > stream_sequence
    ) THEN
        RAISE EXCEPTION 'committed event sequence is behind the stream head'
            USING ERRCODE = '22023';
    END IF;

    INSERT INTO public.committed_events (
        generation, position, predecessor, aggregate_type, aggregate_id, sequence
    ) VALUES (
        active_generation, next_position, previous_position,
        stream_type, stream_id, stream_sequence
    );

    -- A BEFORE trigger can suppress a write without raising an error.
    -- Abort rather than commit an event without its reference or head.
    IF NOT FOUND THEN
        RAISE EXCEPTION 'committed feed reference was not inserted' USING ERRCODE = '55000';
    END IF;

    UPDATE public.committed_feed_anchor
    SET position = next_position
    WHERE singleton AND generation = active_generation;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'committed feed anchor was not updated' USING ERRCODE = '55000';
    END IF;
END;
$$;

REVOKE ALL ON FUNCTION public.append_committed_event(text, text, bigint, text, text, jsonb, jsonb)
FROM PUBLIC;

CREATE FUNCTION public.write_committed_snapshot(
    stream_type text,
    stream_id text,
    covered_sequence bigint,
    next_version bigint,
    snapshot_payload jsonb
) RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    updated_rows bigint;
BEGIN
    IF public.lock_committed_feed() IS NULL OR next_version < 1 THEN
        RAISE EXCEPTION 'invalid committed snapshot write' USING ERRCODE = '55000';
    END IF;

    -- The fence keeps the head stable, including events appended by this transaction.
    IF covered_sequence > COALESCE((
        SELECT MAX(sequence)
        FROM public.events
        WHERE aggregate_type = stream_type
          AND aggregate_id = stream_id
    ), 0) THEN
        RAISE EXCEPTION 'snapshot coverage exceeds stream version' USING ERRCODE = '22023';
    END IF;

    IF next_version = 1 THEN
        INSERT INTO public.snapshots (
            aggregate_type, aggregate_id, last_sequence, snapshot_version, payload
        ) VALUES (stream_type, stream_id, covered_sequence, next_version, snapshot_payload);
    ELSE
        UPDATE public.snapshots
        SET last_sequence = covered_sequence,
            snapshot_version = next_version,
            payload = snapshot_payload,
            timestamp = CURRENT_TIMESTAMP
        WHERE aggregate_type = stream_type
          AND aggregate_id = stream_id
          AND snapshot_version = next_version - 1
          AND last_sequence < covered_sequence;
    END IF;
    GET DIAGNOSTICS updated_rows = ROW_COUNT;
    RETURN updated_rows;
END;
$$;

REVOKE ALL ON FUNCTION public.write_committed_snapshot(text, text, bigint, bigint, jsonb)
FROM PUBLIC;

CREATE FUNCTION public.clear_committed_snapshots(stream_type text) RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    deleted_rows bigint;
BEGIN
    IF public.lock_committed_feed() IS NULL THEN
        RAISE EXCEPTION 'committed feed is not active' USING ERRCODE = '55000';
    END IF;

    -- Dropping a snapshot requires a replayable prefix, not just a high
    -- enough stream head. Unique sequences make the bounded count exact.
    IF EXISTS (
        SELECT 1
        FROM public.snapshots snapshot
        WHERE snapshot.aggregate_type = stream_type
          AND snapshot.last_sequence <> (
              SELECT COUNT(*)
              FROM public.events event
              WHERE event.aggregate_type = snapshot.aggregate_type
                AND event.aggregate_id = snapshot.aggregate_id
                AND event.sequence BETWEEN 1 AND snapshot.last_sequence
          )
    ) THEN
        RAISE EXCEPTION 'snapshot history is incomplete' USING ERRCODE = '55000';
    END IF;

    DELETE FROM public.snapshots WHERE aggregate_type = stream_type;
    GET DIAGNOSTICS deleted_rows = ROW_COUNT;
    RETURN deleted_rows;
END;
$$;

REVOKE ALL ON FUNCTION public.clear_committed_snapshots(text) FROM PUBLIC;
