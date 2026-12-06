# 生产数据库候选 DDL 与批量交接方案

> 状态：candidate / 未连接、未执行。PostgreSQL 是否作为生产业务数据库由项目组统一确认。
> 本轮标准资产仍以 Parquet 为离线主格式；SQLite 仅用于本地增量匹配与任务状态。

## 1. 落地原则

1. 不替换 Phase 1 Parquet，也不把完整文本无意义复制到多个业务表。
2. `appeal_observation` 保存内部标准化观察记录（L2，受控）；`appeal_message_current` 是当前实体视图或物化视图。
3. `appeal_version_event` 保存版本/去重事件，不复制正文。
4. 分类输入使用 `appeal_classification_input`（L3 脱敏字段）；分类结果独立存储并校验 `message_id + content_hash + version_no`。
5. 城市、平台、部门、批次、快照使用独立主数据/元数据表。
6. 所有时间使用 `timestamptz`；日期使用 `date`；外部编号和行政区划代码使用 `text/varchar`，禁止整数类型。

## 2. 候选 PostgreSQL DDL

```sql
CREATE TABLE appeal_observation (
    observation_id text PRIMARY KEY,
    message_id text NOT NULL,
    source_id text NOT NULL,
    platform_id text,
    external_id text,
    source_url text,
    source_file_id text NOT NULL,
    source_row_locator text,
    internal_city_id text,
    city_code text,
    province text,
    city text,
    post_date date,
    reply_date date,
    title text,
    content text,
    reply text,
    dept text,
    ctype_raw text,
    content_hash text NOT NULL,
    identity_key text NOT NULL,
    identity_key_type text NOT NULL,
    version_no integer NOT NULL,
    is_current boolean NOT NULL DEFAULT false,
    dedupe_reason text,
    duplicate_of_observation_id text,
    mapping_status text,
    quality_flags jsonb NOT NULL DEFAULT '[]'::jsonb,
    valid_for_text_analysis boolean NOT NULL DEFAULT false,
    valid_for_time_statistics boolean NOT NULL DEFAULT false,
    valid_for_city_statistics boolean NOT NULL DEFAULT false,
    valid_for_reply_statistics boolean NOT NULL DEFAULT false,
    eligible_for_public_case boolean NOT NULL DEFAULT false,
    schema_version text NOT NULL,
    cleaning_version text NOT NULL,
    ingested_at timestamptz NOT NULL,
    collected_at timestamptz,
    batch_id text NOT NULL
);

CREATE INDEX idx_appeal_identity ON appeal_observation(identity_key, version_no);
CREATE INDEX idx_appeal_current ON appeal_observation(message_id) WHERE is_current;
CREATE INDEX idx_appeal_city_quarter ON appeal_observation(internal_city_id, post_date);
CREATE INDEX idx_appeal_batch ON appeal_observation(batch_id);

CREATE TABLE appeal_version_event (
    event_id bigserial PRIMARY KEY,
    observation_id text NOT NULL,
    message_id text NOT NULL,
    identity_key text NOT NULL,
    version_no integer NOT NULL,
    is_current boolean NOT NULL,
    dedupe_reason text,
    duplicate_of_observation_id text,
    source_file_id text,
    source_order bigint,
    event_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE appeal_classification_input (
    message_id text PRIMARY KEY,
    content_hash text NOT NULL,
    title_masked text,
    content_masked text,
    city_code text,
    post_date date,
    ctype_raw text,
    schema_version text NOT NULL,
    cleaning_version text NOT NULL,
    classification_status text NOT NULL
);

CREATE TABLE appeal_classification_result (
    message_id text NOT NULL,
    content_hash text NOT NULL,
    topic_l1_id text,
    topic_l2_id text,
    classification_status text NOT NULL,
    confidence numeric(6,5),
    model_version text NOT NULL,
    taxonomy_version text NOT NULL,
    classified_at timestamptz NOT NULL,
    imported_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (message_id, content_hash, model_version, taxonomy_version)
);

CREATE TABLE dim_city (
    internal_city_id text PRIMARY KEY,
    official_admin_code text UNIQUE,
    official_name text,
    province text,
    admin_level text,
    parent_admin_code text,
    division_version text,
    mapping_evidence text,
    mapping_status text NOT NULL
);

CREATE TABLE dim_platform (
    platform_id text PRIMARY KEY,
    platform_key text,
    platform_name text,
    mapping_status text,
    mapping_version text
);

CREATE TABLE dim_department (
    department_id text PRIMARY KEY,
    raw_name text,
    normalized_name text,
    function_type text,
    admin_region text,
    is_functional_department boolean,
    mapping_evidence text,
    mapping_status text
);

CREATE TABLE ingest_batch (
    batch_id text PRIMARY KEY,
    file_sha256 text NOT NULL,
    record_count bigint NOT NULL,
    coverage text,
    status text NOT NULL,
    observation_cutoff date,
    ingested_at timestamptz NOT NULL,
    UNIQUE (batch_id, file_sha256)
);

CREATE TABLE data_release (
    snapshot_id text PRIMARY KEY,
    release_status text NOT NULL,
    manifest_sha256 text NOT NULL,
    observation_count bigint,
    current_count bigint,
    published_at timestamptz,
    rolled_back_at timestamptz
);
```

## 3. 批量导入/导出

- **Parquet → PostgreSQL**：由后端使用其批准的批处理工具执行 staging 表导入，再以 `message_id/observation_id` 幂等 upsert；不在数据清洗 CLI 中直接连接生产库。
- **PostgreSQL → Parquet**：按 `batch_id/snapshot_id` 导出，保留 Schema/cleaning version 和文件 SHA256。
- **分类结果回写**：先导出 `appeal_classification_input`，下游返回 JSONL/Parquet，清洗侧校验后生成结果数据集，再由后端事务导入。
- **回滚**：保留不可变快照与发布清单；数据库按快照批次恢复或切换物化视图，不删除历史版本。

## 4. 待确认

- 生产 PostgreSQL 版本、扩展、连接方式、权限和变更审批。
- 当前实体采用视图还是物化视图，以及更新频率。
- 文本字段是否进入生产库，或仅保存受控 Parquet 指针。
- 备份、保留周期、审计日志和 PII 访问控制。
