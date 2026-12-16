//! Check both effective runtime permissions and grants that bypass the writer fence.

use sqlx::PgConnection;

use super::OpenFeedError;

pub(crate) async fn verify_runtime_feed_access(pool: &sqlx::PgPool) -> Result<(), OpenFeedError> {
    let mut connection = pool.acquire().await?;
    validate_runtime_feed_access(&mut connection).await
}

pub(super) async fn validate_runtime_feed_access(
    connection: &mut PgConnection,
) -> Result<(), OpenFeedError> {
    let (login, effective_role): (String, String) =
        sqlx::query_as("SELECT session_user::text, current_user::text")
            .fetch_one(&mut *connection)
            .await?;
    if login != effective_role || !has_restricted_feed_access(connection, &login).await? {
        return Err(OpenFeedError::IncompatibleWriter);
    }
    Ok(())
}

pub(super) async fn has_restricted_feed_access(
    connection: &mut PgConnection,
    role: &str,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        r"
        WITH runtime AS (
            SELECT oid
            FROM pg_catalog.pg_roles
            WHERE rolname::text = $1 AND rolcanlogin
        ),
        -- Membership can expose privileges even when they are not inherited at login.
        reachable AS (
            SELECT role.oid, rolsuper, rolcreaterole
            FROM pg_catalog.pg_roles role
            WHERE pg_catalog.pg_has_role((SELECT oid FROM runtime), role.oid, 'MEMBER')
        ),
        protected AS (
            SELECT pg_catalog.to_regclass('public.' || name) AS oid
            FROM unnest(ARRAY[
                'events', 'snapshots', 'committed_events', 'committed_feed_anchor',
                'committed_feed_lifecycle', '_sqlx_migrations'
            ]) AS names(name)
        ),
        -- Even an unrelated writer could append history without a feed reference.
        -- PostgreSQL records table and individual column grants separately.
        unexpected_writers AS (
            SELECT FROM protected relation
            JOIN pg_catalog.pg_class stored ON stored.oid = relation.oid
            CROSS JOIN LATERAL pg_catalog.aclexplode(stored.relacl) AS grant_entry
            WHERE grant_entry.grantee <> stored.relowner
              AND grant_entry.privilege_type IN ('INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'TRIGGER')

            UNION ALL

            SELECT FROM protected relation
            JOIN pg_catalog.pg_class stored ON stored.oid = relation.oid
            JOIN pg_catalog.pg_attribute attribute ON attribute.attrelid = stored.oid
            CROSS JOIN LATERAL pg_catalog.aclexplode(attribute.attacl) AS grant_entry
            WHERE grant_entry.grantee <> stored.relowner
              AND grant_entry.privilege_type IN ('INSERT', 'UPDATE')
        ),
        -- Predefined role privileges do not appear in relation ACLs. Check
        -- CONNECT on the group itself and on roles that can assume it.
        unrestricted_writers AS (
            SELECT FROM pg_catalog.pg_roles role
            WHERE NOT role.rolsuper
              AND pg_catalog.pg_has_role(role.oid, 'pg_write_all_data', 'MEMBER')
              AND pg_catalog.has_database_privilege(
                  role.oid, pg_catalog.current_database(), 'CONNECT'
              )
        ),
        routines AS (
            SELECT pg_catalog.to_regprocedure(signature) AS oid, is_private
            FROM (VALUES
                ('public.has_committed_feed_metadata()', false),
                ('public.lock_committed_feed()', true),
                ('public.append_committed_event(text,text,bigint,text,text,jsonb,jsonb)', true),
                ('public.write_committed_snapshot(text,text,bigint,bigint,jsonb)', true),
                ('public.clear_committed_snapshots(text)', true)
            ) AS signatures(signature, is_private)
        ),
        -- Queue writes and temporary replay staging are allowed; history writes are not.
        usable_runtime AS (
            SELECT FROM runtime
            WHERE pg_catalog.has_schema_privilege(runtime.oid, 'public', 'USAGE')
              AND pg_catalog.has_database_privilege(
                  runtime.oid, pg_catalog.current_database(), 'TEMPORARY'
              )
        ),
        missing_queue_privileges AS (
            SELECT FROM unnest(ARRAY['SELECT', 'INSERT', 'UPDATE', 'DELETE']) AS required(privilege)
            WHERE NOT pg_catalog.has_table_privilege(
                (SELECT oid FROM runtime),
                pg_catalog.to_regclass('public.job_queue_projection'),
                required.privilege
            )
        ),
        privileged_roles AS (
            SELECT FROM reachable role
            WHERE role.rolsuper OR role.rolcreaterole
               OR pg_catalog.has_schema_privilege(role.oid, 'public', 'CREATE')
        ),
        unsafe_tables AS (
            SELECT FROM protected relation
            LEFT JOIN pg_catalog.pg_class stored ON stored.oid = relation.oid
            WHERE relation.oid IS NULL
               OR stored.relowner IN (SELECT oid FROM reachable)
               OR NOT pg_catalog.has_table_privilege((SELECT oid FROM runtime), relation.oid, 'SELECT')
               OR EXISTS (
                    SELECT FROM reachable role
                    WHERE pg_catalog.has_table_privilege(
                        role.oid, relation.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER'
                    ) OR pg_catalog.has_any_column_privilege(
                        role.oid, relation.oid, 'INSERT,UPDATE'
                    )
               )
        ),
        -- The runtime may call these routines, but must not control their definitions.
        unsafe_routines AS (
            SELECT FROM routines required
            LEFT JOIN pg_catalog.pg_proc routine ON routine.oid = required.oid
            WHERE routine.oid IS NULL OR NOT routine.prosecdef
               OR NOT coalesce('search_path=pg_catalog, pg_temp' = ANY(routine.proconfig), false)
               OR NOT pg_catalog.has_function_privilege((SELECT oid FROM runtime), routine.oid, 'EXECUTE')
               OR routine.proowner IN (SELECT oid FROM reachable)
               -- A NULL function ACL defaults to PUBLIC EXECUTE (grantee zero).
               OR (required.is_private AND EXISTS (
                   SELECT FROM pg_catalog.aclexplode(COALESCE(
                       routine.proacl, pg_catalog.acldefault('f', routine.proowner)
                   )) AS permission
                   WHERE permission.grantee = 0 AND permission.privilege_type = 'EXECUTE'
               ))
        )
        -- Resolve public objects only after establishing schema USAGE.
        SELECT CASE WHEN NOT EXISTS (SELECT FROM usable_runtime) THEN FALSE
        ELSE pg_catalog.to_regclass('public.job_queue_projection') IS NOT NULL
           AND NOT EXISTS (SELECT FROM missing_queue_privileges)
           AND NOT EXISTS (SELECT FROM privileged_roles)
           AND NOT EXISTS (SELECT FROM unexpected_writers)
           AND NOT EXISTS (SELECT FROM unrestricted_writers)
           AND NOT EXISTS (SELECT FROM unsafe_tables)
           AND NOT EXISTS (SELECT FROM unsafe_routines)
        END
        ",
    )
    .bind(role)
    .fetch_one(connection)
    .await
}
