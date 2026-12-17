-- A restricted pool can omit application schemas, but another usable schema
-- ahead of public could redirect unqualified application writes.
SELECT COALESCE((
    SELECT name <> 'public'
    FROM pg_catalog.unnest(pg_catalog.current_schemas(false))
         WITH ORDINALITY AS path(name, ordinal)
    WHERE name <> 'pg_catalog'
    ORDER BY ordinal
    LIMIT 1
), false) AS "alternate!"
