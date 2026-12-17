-- A partial, deferred or invalid index cannot guarantee a single successor.
-- NULLS NOT DISTINCT also protects the first reference in each generation.
SELECT EXISTS (
    SELECT FROM pg_catalog.pg_index idx
    JOIN pg_catalog.pg_attribute generation
      ON generation.attrelid = idx.indrelid AND generation.attname = 'generation'
    JOIN pg_catalog.pg_attribute predecessor
      ON predecessor.attrelid = idx.indrelid AND predecessor.attname = 'predecessor'
    WHERE idx.indrelid = pg_catalog.to_regclass('public.committed_events')
      AND idx.indisunique AND idx.indisvalid AND idx.indisready AND idx.indimmediate
      AND idx.indnullsnotdistinct AND idx.indpred IS NULL
      AND idx.indnkeyatts = 2
      AND idx.indkey[0] = generation.attnum
      AND idx.indkey[1] = predecessor.attnum
) AS "enforced!"
