-- Both placeholders are quoted PostgreSQL identifiers, not bind parameters.
-- Publish these grants only after checking effective access in this transaction.
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT CONNECT, TEMPORARY ON DATABASE {database_identifier} TO {role_identifier};
GRANT USAGE ON SCHEMA public TO {role_identifier};

-- History is read-only outside the fenced routines. The queue is derived state.
GRANT SELECT ON
    public.events,
    public.snapshots,
    public.committed_events,
    public.committed_feed_anchor,
    public.committed_feed_lifecycle,
    public._sqlx_migrations
TO {role_identifier};

GRANT SELECT, INSERT, UPDATE, DELETE ON public.job_queue_projection TO {role_identifier};

GRANT EXECUTE ON FUNCTION
    public.lock_committed_feed(),
    public.append_committed_event(text, text, bigint, text, text, jsonb, jsonb),
    public.write_committed_snapshot(text, text, bigint, bigint, jsonb),
    public.clear_committed_snapshots(text)
TO {role_identifier};
