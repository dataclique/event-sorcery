-- Ordinary writers need to detect the fence without reading feed tables.
-- Any surviving metadata counts: a partial restore must not bypass the lock.
CREATE FUNCTION public.has_committed_feed_metadata() RETURNS boolean
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
    SELECT EXISTS (SELECT 1 FROM public.committed_feed_lifecycle)
        OR EXISTS (SELECT 1 FROM public.committed_feed_anchor)
        OR EXISTS (SELECT 1 FROM public.committed_events);
$$;

GRANT EXECUTE ON FUNCTION public.has_committed_feed_metadata() TO PUBLIC;
