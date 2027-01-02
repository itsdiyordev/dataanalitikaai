-- =============================================================================
-- Autonomous AI Data Analyst Platform — Restricted Audit Writer Role
-- =============================================================================
-- TASK 1.10 (manual DBA provisioning script — NOT executed automatically).
-- Contains NO passwords and does NOT create login credentials.
--
-- Privileges granted for append-only audit trail writing (FR-083, SEC-019):
--   - USAGE on schema `public`
--   - SELECT on `public.audit_events` (needed to read the latest chain head
--     under pg_advisory_xact_lock when linking the next event)
--   - INSERT on `public.audit_events`
--
-- Explicitly NOT granted:
--   - UPDATE, DELETE, TRUNCATE, table ownership
--   - SUPERUSER, CREATEDB, CREATEROLE, bypass of triggers
--
-- IMPORTANT PostgreSQL privilege model note:
--   - Revoking privileges from a table owner or superuser does NOT protect
--     against that owner or superuser (they can alter privileges or disable
--     triggers).
--   - Production API runtime MUST connect as a non-owner, non-superuser login
--     role granted `ada_audit_writer` (separate from the Alembic migration and
--     DBA administrative account).
--   - Local development / CI setups using the database owner role do NOT
--     provide production-grade role separation; verify the intended runtime
--     model with a non-owner `NOINHERIT` login granted `ada_audit_writer`
--     using `WITH INHERIT TRUE, SET FALSE`.
--
-- Why `ada_api_runtime` stays `NOINHERIT` while membership uses
-- `WITH INHERIT TRUE, SET FALSE` (PostgreSQL 16+ / 18):
--   - Keeping `NOINHERIT` on the login role prevents unintended automatic
--     inheritance from any future role memberships added accidentally.
--   - `INHERIT TRUE` on this specific grant lets ordinary API requests execute
--     `SELECT` and `INSERT` on `public.audit_events` without issuing `SET ROLE`.
--   - `SET FALSE` explicitly forbids switching into `ada_audit_writer` via
--     `SET ROLE ada_audit_writer`.
--
-- DBA login provisioning example (replace placeholder password in secret vault):
--   CREATE ROLE ada_api_runtime LOGIN PASSWORD '<from-secret-manager>'
--       NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
--   GRANT ada_audit_writer TO ada_api_runtime
--       WITH INHERIT TRUE, SET FALSE;
--   -- Grant least-privilege table access required by other API modules separately.
-- =============================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ada_audit_writer') THEN
        CREATE ROLE ada_audit_writer NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    END IF;
END
$$;

REVOKE ALL ON TABLE public.audit_events FROM ada_audit_writer;
GRANT USAGE ON SCHEMA public TO ada_audit_writer;
GRANT SELECT, INSERT ON TABLE public.audit_events TO ada_audit_writer;
