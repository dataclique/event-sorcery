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

    IF EXISTS (
        SELECT 1 FROM public.snapshots snapshot
        WHERE snapshot.aggregate_type = stream_type AND snapshot.last_sequence <> (
            SELECT COUNT(*) FROM public.events event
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
