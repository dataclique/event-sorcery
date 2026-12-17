-- Prefer an existing store over an empty schema earlier in the search path.
-- For a fresh store, keep the first usable schema as the bootstrap target.
SELECT path.schema::text AS "schema!"
FROM pg_catalog.unnest(pg_catalog.current_schemas(false))
     WITH ORDINALITY AS path(schema, position)
WHERE path.schema <> 'pg_catalog'
ORDER BY EXISTS (
    SELECT FROM pg_catalog.pg_class relation
    JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
    WHERE namespace.nspname = path.schema
      AND relation.relname = 'events'
      AND relation.relkind IN ('r', 'p')
) DESC, path.position
LIMIT 1
