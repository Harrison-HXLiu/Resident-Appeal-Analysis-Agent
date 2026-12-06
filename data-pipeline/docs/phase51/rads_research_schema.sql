-- RADS Phase 5.1 research database schema (PostgreSQL 16 + pgvector + pg_trgm).
-- Applied by the data-pipeline import tool; idempotent.

CREATE SCHEMA IF NOT EXISTS rads_research;
CREATE SCHEMA IF NOT EXISTS rads_search;
CREATE SCHEMA IF NOT EXISTS rads_business;

-- ---------------------------------------------------------------------------
-- Identity-level research table (one row per current identity)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rads_research.research_identity (
  message_id              text PRIMARY KEY,
  record_key              text NOT NULL,
  release_id              text NOT NULL,
  reporting_city_id       text NOT NULL,
  reporting_city_name     text,
  reporting_province      text,
  reporting_region        text,
  quarter_effective       text,
  post_year               smallint,
  post_month              smallint,
  post_date_effective     date,
  post_status             smallint,
  reply_date_effective    date,
  reply_status            smallint,
  interval_status         smallint,
  reply_interval_days     integer,
  department_normalized   text,
  platform_raw            text,
  raw_category            text,
  observed_ctype          text,
  predicted_ctype         text,
  ctype_confidence        real,
  v3_topic_l1_id          text,
  v3_topic_l2_id          text,
  l1_confidence           real,
  l2_confidence           real,
  v3_status               text,
  v3_ctype_status         text,
  data_quality_status     text,
  privacy_review_status   text,
  statistics_eligible     boolean NOT NULL,
  geo_status              text NOT NULL,
  duplicate_status        text,
  canonical_message_id    text,
  search_eligible         boolean NOT NULL DEFAULT false
);

CREATE INDEX IF NOT EXISTS idx_ri_city_quarter ON rads_research.research_identity (reporting_city_id, quarter_effective);
CREATE INDEX IF NOT EXISTS idx_ri_quarter ON rads_research.research_identity (quarter_effective);
CREATE INDEX IF NOT EXISTS idx_ri_l1 ON rads_research.research_identity (v3_topic_l1_id);
CREATE INDEX IF NOT EXISTS idx_ri_l2 ON rads_research.research_identity (v3_topic_l2_id);
CREATE INDEX IF NOT EXISTS idx_ri_ctype ON rads_research.research_identity (predicted_ctype);
CREATE INDEX IF NOT EXISTS idx_ri_dept ON rads_research.research_identity (department_normalized);
CREATE INDEX IF NOT EXISTS idx_ri_platform ON rads_research.research_identity (platform_raw);
CREATE INDEX IF NOT EXISTS idx_ri_eligible ON rads_research.research_identity (statistics_eligible);

-- ---------------------------------------------------------------------------
-- Search documents (only search-eligible, masked text)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rads_search.search_document (
  message_id     text PRIMARY KEY,
  reporting_city_id text,
  quarter_effective text,
  v3_topic_l1_id text,
  v3_topic_l2_id text,
  predicted_ctype text,
  title_masked   text NOT NULL DEFAULT '',
  content_masked text NOT NULL DEFAULT '',
  text_len       integer NOT NULL DEFAULT 0,
  tsv            tsvector
);

CREATE INDEX IF NOT EXISTS idx_sd_tsv ON rads_search.search_document USING gin (tsv);
CREATE INDEX IF NOT EXISTS idx_sd_city_quarter ON rads_search.search_document (reporting_city_id, quarter_effective);
CREATE INDEX IF NOT EXISTS idx_sd_l2 ON rads_search.search_document (v3_topic_l2_id);
CREATE INDEX IF NOT EXISTS idx_sd_title_trgm ON rads_search.search_document USING gin (title_masked gin_trgm_ops);

-- ---------------------------------------------------------------------------
-- Registries and release bookkeeping
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rads_research.release_registry (
  release_id         text PRIMARY KEY,
  statistics_version text,
  taxonomy_version   text,
  template_version   text,
  manifest_sha256    text,
  installed_at       timestamptz NOT NULL DEFAULT now(),
  status             text NOT NULL
);

CREATE TABLE IF NOT EXISTS rads_research.ingestion_batch (
  batch_id     text PRIMARY KEY,
  release_id   text NOT NULL,
  source_file  text NOT NULL,
  rows         bigint NOT NULL,
  bytes        bigint,
  sha256       text,
  started_at   timestamptz NOT NULL DEFAULT now(),
  finished_at  timestamptz,
  status       text NOT NULL,
  detail       text
);
