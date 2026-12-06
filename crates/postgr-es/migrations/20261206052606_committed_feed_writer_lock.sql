CREATE FUNCTION public.lock_committed_feed() RETURNS uuid
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    active_generation uuid;
BEGIN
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
