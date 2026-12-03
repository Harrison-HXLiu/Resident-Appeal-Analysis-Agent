# Phase 1 Operations

## Standard PowerShell prefix

```powershell
$env:PYTHONNOUSERSITE='1'
$env:PYTHONPATH='src'
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD='1'
$python='python'  # 或 RADS_PYTHON 指定的项目批准解释器
```

Do not install or upgrade packages. `sitecustomize.py` appends the user site only as a lowest-priority fallback for missing packages such as `openpyxl`; PulseWeave packages remain first.

## Pipeline

```powershell
& $python national-agent/scripts/pipeline_cli.py build-registries
& $python national-agent/scripts/pipeline_cli.py run --sample
& $python national-agent/scripts/pipeline_cli.py run
& $python national-agent/scripts/pipeline_cli.py validate
```

- Full output: `warehouse/{bronze,silver,enriched,gold,releases}`.
- Evidence: `_phase1_evidence/pipeline/`.
- Checkpoints: `_phase1_evidence/pipeline/checkpoints/checkpoint.json`.
- A second `run` with unchanged inputs must reuse completed files and produce identical content hashes.
- Raw `data/` is never written or copied.

## Classification pilot

```powershell
& $python national-agent/scripts/classification_cli.py dictionary
& $python national-agent/scripts/classification_cli.py env-check
& $python national-agent/scripts/classification_cli.py sample --target 2500 --max-candidates 3000 --review 400
& $python national-agent/scripts/classification_cli.py train --model logistic_regression --backend auto
& $python national-agent/scripts/classification_cli.py train --model linear_svc --backend auto --output warehouse/releases/classification_pilot/weak_label_linearsvc.pkl
& $python national-agent/scripts/classification_cli.py benchmark --sizes 10000 100000 --rule B --models warehouse/releases/classification_pilot/weak_label_model.pkl warehouse/releases/classification_pilot/weak_label_linearsvc.pkl
```

Weak labels measure pipeline behavior only. Accuracy reporting requires independently reviewed, approved gold labels. Embedding remains blocked without a local model; DeepSeek remains blocked without explicit offline authorization and a loopback transport.

## Collection

```powershell
& $python national-agent/scripts/collection_cli.py --help
```

All ten candidate adapters are `BLOCKED` until written authorization is recorded. The default transport refuses network access. Do not remove the authorization gate or reuse legacy TLS-verification bypasses.

## Read-only API

```powershell
& $python national-agent/scripts/build_gold.py --mode pipeline --input-dir warehouse/gold --output-dir warehouse/gold_api
$env:NATIONAL_GOLD_DIR='<OUTPUT_ROOT>\warehouse\gold_api'
& $python -m uvicorn national_agent.api.app:app --host 127.0.0.1 --port 8000
```

Endpoints:

- `GET /health`
- `GET /api/v1/map-index`
- `GET /api/v1/cities`
- `GET /api/v1/cities/{city_code}/quarters`
- `GET /api/v1/cities/{city_code}/reports/{quarter}`
- `GET /api/v1/data-release`

The service loads precomputed gold once at startup. Request handlers do not scan raw data, classify text, or call LLMs.

## Acceptance

```powershell
& .\national-agent\scripts\run_acceptance.ps1
```

This runs the full test suite, compile checks, pipeline validation, API example schema validation, raw-source integrity checks, sensitive-pattern scan, Git tracked-path checks, and writes `_phase1_evidence/tests/phase1_acceptance.json`.
