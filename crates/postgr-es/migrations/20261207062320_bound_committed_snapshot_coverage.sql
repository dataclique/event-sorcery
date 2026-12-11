CREATE OR REPLACE FUNCTION public.write_committed_snapshot(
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
        WHERE aggregate_type = stream_type AND aggregate_id = stream_id
    ), 0) THEN
        RAISE EXCEPTION 'snapshot coverage exceeds stream version' USING ERRCODE = '22023';
    END IF;

    IF next_version = 1 THEN
        INSERT INTO public.snapshots (
            aggregate_type, aggregate_id, last_sequence, snapshot_version, payload
        ) VALUES (stream_type, stream_id, covered_sequence, next_version, snapshot_payload);
    ELSE
        UPDATE public.snapshots
        SET last_sequence = covered_sequence, snapshot_version = next_version,
            payload = snapshot_payload, timestamp = CURRENT_TIMESTAMP
        WHERE aggregate_type = stream_type AND aggregate_id = stream_id
          AND snapshot_version = next_version - 1 AND last_sequence < covered_sequence;
    END IF;
    GET DIAGNOSTICS updated_rows = ROW_COUNT;
    RETURN updated_rows;
END;
$$;
