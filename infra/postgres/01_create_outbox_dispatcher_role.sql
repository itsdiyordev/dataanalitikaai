-- =============================================================================
-- Autonomous AI Data Analyst Platform — Restricted Outbox Dispatcher Role
-- =============================================================================
-- TASK 1.7.3 (manual DBA provisioning script — NOT run automatically in prod).
-- Contains NO passwords and does NOT create login credentials.
--
-- Privileges granted for claim/lease/retry/publish-completion (TASK 1.7.4):
--   - USAGE on schema `public`
--   - SELECT on `public.outbox_events`
--   - UPDATE ONLY on delivery metadata columns:
--       attempt_count, next_attempt_at, published_at, lease_owner,
--       lease_expires_at, last_error_code, last_error_at, dead_lettered_at
--
-- Explicitly NOT granted:
--   - INSERT, DELETE, TRUNCATE, table ownership
--   - UPDATE on `max_attempts` (dispatcher must not raise its own retry limit)
--   - UPDATE on `id`, `event_type`, `schema_version`, `aggregate_type`,
--     `aggregate_id`, `payload`, `correlation_id`, `idempotency_key`,
--     or `created_at`
--   - Access to any unrelated application tables.
--
-- DBA login provisioning example (replace placeholder password in secret vault):
--   CREATE ROLE ada_dispatcher_login LOGIN PASSWORD '<from-secret-manager>';
--   GRANT ada_outbox_dispatcher TO ada_dispatcher_login;
-- =============================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ada_outbox_dispatcher') THEN
        CREATE ROLE ada_outbox_dispatcher NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    END IF;
END
$$;

REVOKE ALL ON TABLE public.outbox_events FROM ada_outbox_dispatcher;
GRANT USAGE ON SCHEMA public TO ada_outbox_dispatcher;
GRANT SELECT ON TABLE public.outbox_events TO ada_outbox_dispatcher;
GRANT UPDATE (
    attempt_count,
    next_attempt_at,
    published_at,
    lease_owner,
    lease_expires_at,
    last_error_code,
    last_error_at,
    dead_lettered_at
) ON TABLE public.outbox_events TO ada_outbox_dispatcher;
