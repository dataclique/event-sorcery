-- Resolve the target before creating the temporary replay spool. A temporary
-- relation with the same name must never receive the published rows.
SELECT pg_catalog.format('%I.%I', namespace.nspname, relation.relname) AS "target!"
FROM pg_catalog.pg_class relation
JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
WHERE relation.oid = pg_catalog.to_regclass($1)
  AND relation.relpersistence <> 't'
