# RADS Phase 8.2 Candidate Data Contract (v1 candidate)

Status: **candidate contract for `rads-product-8.2.0-candidate`; not production-frozen.**
Frozen production contract v1.0 (`CONTRACT_VERSION.json`, `phase42-api-1.0.0`) remains authoritative for the 48 legacy paths; this candidate contract is additive and backward compatible.

## 1. Compatibility
- Keep all 48 legacy paths and response fields unchanged (`API_VERSION=phase42-api-1.0.0`, `SCHEMA_VERSION=phase42-response-1.0.0`).
- Additive candidate paths (total candidate paths = 50):
  - `GET /api/v1/attributes/overview` (alias: `GET /attributes/overview`).
- No legacy path removed or renamed. `removed_vs_legacy` must stay empty (see `CANDIDATE_API_CONTRACT_DELTA_V1.json`).

## 2. Release metadata additions (`GET /api/v1/data/versions` and envelope where applicable)
Optional fields emitted only when configured/present in the release:
- `topic_classification_version` (candidate: `phase82-v3_r16-constrained`)
- `attributes_version` (candidate: `phase82-four-dim-v1`)
- `attribute_model_version` (candidate: `phase82-attr_r16`)
- `active_attributes`: `["nature", "sentiment", "response_efficiency", "response_mode"]`
- `retired_attributes`: `["ctype"]` — legacy `ctype` fields remain in legacy API payloads for compatibility, but the Phase 8.2 frontend hides them when listed here.
- `release_generated_at`: UTC timestamp from `RELEASE_MANIFEST.json` (`generated_at_utc`).
- `data_updated_at`: release data update timestamp if recorded; omitted/`null` means "未记录" (never infer from response time).

## 3. Capabilities additions (`GET /api/v1/capabilities`)
- `release_features.four_dim_attributes`: boolean true iff `statistics/attributes_overview.json` exists in the release.
- `release_features.attributes_endpoint`: `/api/v1/attributes/overview`.
- `release_features.active_attributes`, `release_features.retired_attributes`, `release_features.attributes_version`.

## 4. Four-dimension attributes endpoint
- `GET /api/v1/attributes/overview` returns the standard envelope with `data = statistics/attributes_overview.json` (schema `rads-phase82-attributes-overview-v1`, schema file `PHASE82_ATTRIBUTES_OVERVIEW_SCHEMA_V1.json`), plus `limitations` mirrored from the file.
- Dimensions are exactly the four retained attributes: `nature` (诉求性质), `sentiment` (情感倾向), `response_efficiency` (政府回应效率; metric name `已记录回复时间差`), `response_mode` (政府回应方式).
- If the release does not contain `statistics/attributes_overview.json` (e.g., legacy 6.0), return HTTP 503 with an explicit message; **never fabricate data**.
- All values are AI reference / deterministic date arithmetic; no human gold claim. Legacy `ctype` must not appear in the new-release frontend research display.

## 5. Taxonomy and topic IDs
- `taxonomy_version=rads-taxonomy-v0.1-l1-confirmed`: 18 L1 (`L01`–`L18`, L01 renamed 住房及服务), 158 L2 (`T001`–`T160`, T022/T028 unused).
- Product parquet tables must use V0.1 IDs. Legacy `c01`/`c01s01` IDs are invalid in a V0.1 release and fail the release validator.

## 6. Data drop validation (before staging/publication)
- Run `data-pipeline/scripts/rads_validate_phase82_release.py --release-dir <dir>`:
  - `READY` (exit 0): config + taxonomy 18/158 + 21 product files + attributes file + topic IDs all V0.1 + manifest consistent.
  - `DATA_PENDING` (exit 2): config/taxonomy/attributes valid but product tables missing (current skeleton state).
  - `FAIL` (exit 1): invalid/legacy topic IDs, taxonomy/config mismatch, invalid attributes or manifest.
- Staging compose `docker-compose.staging82.yml` requires `READY` + approval; production switch requires separate written approval; CURRENT untouched.
