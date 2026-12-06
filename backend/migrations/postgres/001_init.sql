-- Initial schema for the RADS business state database (PostgreSQL).
-- Semantically identical to migrations/sqlite/001_init.sql.
CREATE TABLE IF NOT EXISTS export_task (
  task_id TEXT PRIMARY KEY,
  release_id TEXT NOT NULL,
  report_id TEXT NOT NULL,
  city_id TEXT NOT NULL,
  quarter TEXT NOT NULL,
  format TEXT NOT NULL,
  status TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  owner_scope TEXT NOT NULL,
  artifact_key TEXT,
  artifact_bytes BIGINT,
  artifact_sha256 TEXT,
  error_code TEXT,
  idempotency_key TEXT UNIQUE
);
CREATE INDEX IF NOT EXISTS idx_task_owner ON export_task(owner_scope, created_at);
CREATE INDEX IF NOT EXISTS idx_task_city ON export_task(city_id, quarter);
CREATE INDEX IF NOT EXISTS idx_task_expiry ON export_task(expires_at);
CREATE TABLE IF NOT EXISTS release_registry (
  release_id TEXT PRIMARY KEY,
  statistics_version TEXT,
  taxonomy_version TEXT,
  template_version TEXT,
  manifest_sha256 TEXT,
  installed_at TEXT,
  status TEXT
);
