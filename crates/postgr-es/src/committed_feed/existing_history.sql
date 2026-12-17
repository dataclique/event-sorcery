-- Activation holds the lifecycle lock and has drained ordinary writers.
-- Even a queue seed or a surviving anchor rules out a fresh generation.
SELECT EXISTS (SELECT FROM public.events)
    OR EXISTS (SELECT FROM public.snapshots)
    OR EXISTS (SELECT FROM public.job_queue_projection)
    OR EXISTS (SELECT FROM public.committed_events)
    OR EXISTS (SELECT FROM public.committed_feed_anchor) AS "existing!"
