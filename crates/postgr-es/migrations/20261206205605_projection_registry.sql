-- Catalog of registered deterministic projections, their checkpoint tables, and active revisions.
CREATE TABLE public.projection_registry (
    projection_id TEXT PRIMARY KEY CHECK (projection_id <> ''),
    token TEXT NOT NULL UNIQUE CHECK (token <> ''),
    retired BOOLEAN NOT NULL,
    table_schema TEXT NOT NULL CHECK (table_schema <> ''),
    table_name TEXT NOT NULL CHECK (table_name <> ''),
    schema_version BIGINT NOT NULL CHECK (schema_version > 0),
    configuration_revision TEXT NOT NULL CHECK (configuration_revision <> '')
);
