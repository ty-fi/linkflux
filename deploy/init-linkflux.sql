-- Optional: give linkflux its own login role that can only touch its own schema.
-- Run once against Miniflux's database as a superuser, e.g.:
--   docker compose exec -T db psql -U miniflux miniflux < deploy/init-linkflux.sql
-- linkflux reads entries through the Miniflux API, so it needs no access to Miniflux's tables.
CREATE ROLE linkflux LOGIN PASSWORD 'change-me';
CREATE SCHEMA IF NOT EXISTS linkflux AUTHORIZATION linkflux;
