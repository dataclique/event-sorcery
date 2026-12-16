-- PostgreSQL materialized view for the Inventory aggregate.
-- Library storage tables (`events`, `snapshots`, `job_queue_projection`,
-- `schema_versions`) are provisioned separately by
-- `PostgresBackend::bootstrap_persistence()`.

CREATE TABLE IF NOT EXISTS inventory_view (
    view_id TEXT PRIMARY KEY,
    version BIGINT NOT NULL CHECK (version > 0),
    payload JSONB NOT NULL
);
