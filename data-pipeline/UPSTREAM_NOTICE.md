# Upstream provenance and reuse record

## Reference project

- Repository: `https://github.com/Harrison-HXLiu/Resident-Appeal-Analysis-Agent`
- Reference and remote `main` HEAD: `80bb25c10dd6d82ded0ff1c2bf1d42804ac467bc`
- Branch: `main`
- Local snapshot: `_upstream/Resident-Appeal-Analysis-Agent/`
- Acquisition: direct `git clone` failed on TCP/443; the exact `main` archive was downloaded through GitHub codeload and extracted. The commit identity was independently confirmed through the GitHub API.
- Snapshot integrity: 38 files; SHA-256 manifest in `_phase1_evidence/upstream/upstream_snapshot_manifest.csv`.

## License and authorization

No LICENSE, LICENCE, COPYING, or NOTICE file was found, and the GitHub API reports `license: null`. Therefore no open-source license can be inferred. The national project records the upstream as an internal reference only. Copying, modifying, redistributing, or publicly deploying derivative upstream code requires explicit authorization from the rights holder.

The upstream `data/苏州.xlsx` is raw resident appeal data and is not copied into `national-agent/` or `warehouse/`.

## Reuse policy

- Reuse engineering ideas and independently implemented patterns: FastAPI service structure, raw/redacted field separation, rule-classification baseline, deterministic statistics, file-hash idempotency, FTS evidence selection, and no-key fallback.
- Do not copy upstream source verbatim while license/authorization is unresolved.
- Do not inherit known unsafe defaults: unauthenticated routes, unbounded uploads, raw-text fallback in RAG, incomplete address redaction, SQLite-only analytics presented as portable, or unvalidated LLM confidence fields.
- Component-level decisions and code evidence are recorded in `_phase1_evidence/upstream/upstream_reuse_matrix.csv` and `_phase1_evidence/upstream/UPSTREAM_REVIEW.md`.
