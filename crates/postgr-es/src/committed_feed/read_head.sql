-- The generation index bounds expose foreign history without a full scan.
WITH extremes AS (
    (SELECT generation FROM public.committed_events ORDER BY generation LIMIT 1)
    UNION ALL
    (SELECT generation FROM public.committed_events ORDER BY generation DESC LIMIT 1)
)
SELECT lifecycle.generation::text AS "generation?",
       anchor.generation::text AS "anchor_generation?",
       anchor.position AS "position?",
       EXISTS (
           SELECT FROM public.committed_events
           WHERE generation = anchor.generation AND position = anchor.position
       ) AS "target_exists!",
       EXISTS (
           SELECT FROM public.committed_events
           WHERE generation = anchor.generation
             AND position > COALESCE(anchor.position, 0)
       ) AS "beyond_head!",
       EXISTS (
           SELECT FROM extremes
           WHERE generation IS DISTINCT FROM anchor.generation
       ) AS "foreign_history!"
-- Preserve absent rows so we can distinguish inactivity from a lost anchor.
FROM (VALUES (TRUE)) AS singleton(present)
LEFT JOIN public.committed_feed_lifecycle lifecycle ON lifecycle.singleton = singleton.present
LEFT JOIN public.committed_feed_anchor anchor ON anchor.singleton = singleton.present
