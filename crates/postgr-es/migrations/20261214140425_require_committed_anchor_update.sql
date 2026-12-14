CREATE OR REPLACE FUNCTION public.append_committed_event(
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
    IF EXISTS (
        SELECT FROM public.events
        WHERE aggregate_type = stream_type AND aggregate_id = stream_id
          AND sequence > stream_sequence
    ) THEN
        RAISE EXCEPTION 'committed event sequence is behind the stream head'
            USING ERRCODE = '22023';
    END IF;

    INSERT INTO public.committed_events (
        generation, position, predecessor, aggregate_type, aggregate_id, sequence
    ) VALUES (active_generation, next_position, previous_position, stream_type, stream_id, stream_sequence);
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
