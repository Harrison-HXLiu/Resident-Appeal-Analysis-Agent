# -*- coding: utf-8 -*-
"""Windowless local Windows bridge for Phase 10 orchestrator LOCAL_WINDOWS tasks (v2 hardened).

- Named mutex single instance (v2); all child subprocesses CREATE_NO_WINDOW; breakaway for cross-session survival.
- claim_token on claim / lease / complete: stale leases are rejected by server and stale local child processes are killed;
  late receipts from old tokens are rejected by orchestrator; completion receipts retry on transport loss (idempotent server-side).
- Formal promotion ONLY through p10_1230_promote_staging_to_deliverables.promote (atomic directory swap, journal, backup,
  rollback). Build -> QA -> WAITING_APPROVAL -> approval event -> unified promotion -> SUCCEEDED. Never self-approves.
"""
from __future__ import annotations

import csv
import ctypes
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

STAGING_ROOT = ROOT / "staging_1230"
OUT_LEDGER = ROOT / "outputs" / "持续强化台账"
WORK_LOG = ROOT / "_workspaces" / "orchestrator_bridge"
WORK_LOG.mkdir(parents=True, exist_ok=True)
STATUS_P = WORK_LOG / "bridge_status.json"
ERR_LOG = WORK_LOG / "bridge_errors.log"

PULSE_PY = r"D:\Anaconda_envs\PulseWeave\python.exe"
AUTODL_SH = str(Path.home() / ".rads_ctl" / "autodlssh.sh")
TENCENT_SH = str(Path.home() / ".rads_ctl" / "tencentssh.sh")
ORCH_REMOTE = "/root/autodl-tmp/p10_offline_work/p10_autonomous_orchestrator.py"
VERIFIER_REMOTE = "/root/autodl-tmp/p10_offline_work/p10_orch_72h_strict_verifier.py"
PY_REMOTE = "/root/autodl-tmp/rads/venv/bin/python"

NO_WIN = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
EXPECTED_WEB_ID = "83c1954904b8206d33d76a51fdb54c86891689d3c6b65d94e38a260ebb545476"
EXPECTED_BACKEND_ID = "343862ceb2f5fe143f04bc912d0cd965e1592e5caf09ffa5698cd691e19711ec"
EXPECTED_WEB_INDEX_SHA256 = "6c975810335a6ec9ff21c9eac8b6144376c391e01320aaeb0abbed5a40cbaefd"
EXPECTED_WEB_IMAGE = "sha256:c5024ea2100fd5daf1affaae766d890431ddfbd44ea78b713ffc7752a02fac25"
EXPECTED_WEB_STATIC_TREE_SHA256 = "cd3552dbd2f974f6d42b0f7ae46074e5fb603c371019f71839ade6b1573822b8"
EXPECTED_WEB_STATIC_FILE_COUNT = 79
EXPECTED_WEB_STARTED_PREFIX = "2026-12-23T04:49:58"
EXPECTED_BACKEND_STARTED_PREFIX = "2026-12-23T01:34:34"

APPROVAL_TOKEN_PATH = ROOT / "outputs" / "P10_1230_PROMOTION_APPROVAL.json"
LATEST_1230_POINTER = STAGING_ROOT / "LATEST_FORMAL_1230_RESULT.json"

EXPECTED_CORE15 = [
    "01 城市数据总览", "02 城市年度分布", "03 城市月度分布", "04 数据连续性",
    "05 城市样本集中度", "06 人口规模匹配", "07 数据异常清单", "08 异地数据检测",
    "09 数据重复情况", "10 内容质量", "11 诉求结构异常", "12 数据来源档案",
    "13 城市影响程度", "14 样本适用性", "15 问题复核记录",
]
FOUR_METHOD_SHEET_NAMES = [
    "00 口径与方法说明", "01 六版本四方法元信息", "02 一级主题四方法全量", "03 二级主题四方法全量",
    "04 年度方向四方法对比", "05 年度变化三项分解", "06 五敏感城市跨版本", "07 五扩展城质量与同比",
    "08 五扩展城年度分布", "09 五扩展城来源文件Top15", "10 337对平与8零单位全表",
]
LOCAL_WHITELIST_TYPES = {
    "TENCENT_PUBLISH_CLOSURE_VERIFY", "MILESTONE_72H_LOCAL_PULL_AND_SHA256", "MILESTONE_1230_FORMAL_REPORT_BUILD",
    "MILESTONE_1230_APPROVAL_PROMOTE_CHECK", "MILESTONE_1231_READONLY_ACCEPTANCE",
}


def _load_pm_ver():
    import importlib
    import p10_1230_promote_staging_to_deliverables as PM
    import p10_1231_delivery_acceptance_verify as VER
    return PM, VER


class StaleLeaseError(RuntimeError):
    pass


def utc_now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def atomic_json(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + f".tmp{os.getpid()}")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    os.replace(tmp, p)


def epoch_utc(s):
    import datetime
    return datetime.datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()


def run_cmd(cmd, timeout=90, input_bytes=None):
    return subprocess.run(cmd, input=input_bytes, capture_output=True, timeout=timeout, creationflags=NO_WIN)


def ssh_auto(cmd_remote, timeout=90, input_bytes=None):
    return run_cmd(["bash", AUTODL_SH, cmd_remote], timeout=timeout, input_bytes=input_bytes)


def ssh_tc(cmd_remote, timeout=120, input_bytes=None):
    return run_cmd(["bash", TENCENT_SH, cmd_remote], timeout=timeout, input_bytes=input_bytes)


def bridge_remote_cli(*cli_args, input_bytes=None, timeout=90):
    arg_s = " ".join(__import__("shlex").quote(str(a)) for a in cli_args)
    p = ssh_auto(f"{PY_REMOTE} -s -B {ORCH_REMOTE} {arg_s}", timeout=timeout, input_bytes=input_bytes)
    if p.returncode != 0:
        raise RuntimeError(f"orchestrator bridge cli rc={p.returncode}: {p.stderr.decode('utf-8','replace')[-400:]}")
    lines = p.stdout.decode("utf-8", "replace").strip().splitlines()
    return json.loads(lines[-1])


def lease_refresh(task_id, claim_token) -> str:
    """Returns 'VALID', 'STALE' (explicit server rejection), or 'TRANSIENT_ERROR' (network/SSH issue)."""
    try:
        r = bridge_remote_cli("--bridge-lease", task_id, "--claim-token", claim_token, timeout=45)
        return "VALID" if r.get("ok") else "STALE"
    except Exception:
        return "TRANSIENT_ERROR"


def run_popen_monitored(cmd, log_path: Path, timeout_s, task_id, claim_token, cwd=None):
    env = dict(os.environ, PYTHONNOUSERSITE="1", PYTHONIOENCODING="utf-8", PYTHONUTF8="1")
    log_path.parent.mkdir(parents=True, exist_ok=True)
    fh = open(log_path, "wb")
    t0 = time.time()
    last_lease = 0.0
    prev_wall = time.time()
    proc = subprocess.Popen(cmd, cwd=str(cwd or ROOT), stdin=subprocess.DEVNULL, stdout=fh, stderr=subprocess.STDOUT, env=env, creationflags=NO_WIN)
    try:
        while True:
            now = time.time()
            if now - prev_wall > 120:
                # System sleep/resume detected: check lease ownership immediately before continuing
                last_lease = 0.0
            prev_wall = now
            rc = proc.poll()
            if rc is not None:
                return rc, round(now - t0, 1)
            if now - t0 > timeout_s:
                subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"], capture_output=True, creationflags=NO_WIN)
                return -9, round(now - t0, 1)
            if now - last_lease >= 45:
                lr = lease_refresh(task_id, claim_token)
                if lr == "STALE":
                    subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"], capture_output=True, creationflags=NO_WIN)
                    raise StaleLeaseError(f"lease lost on server for task {task_id}; local stale child terminated immediately")
                last_lease = now
            time.sleep(5)
    finally:
        fh.close()


def dir_signature(p: Path):
    if not p.exists():
        return {}
    return {str(f.relative_to(p)): (f.stat().st_size, f.stat().st_mtime_ns) for f in p.rglob("*") if f.is_file()}


def write_bridge_result(task, status, acceptance_ok, summary, output_path=None, error_msg=None):
    """Idempotent server-side receipt with bounded retry on network loss. Stale token -> stop retrying."""
    tid = task["task_id"]
    tok = task.get("claim_token") or ""
    body = {"claim_token": tok, "status": status, "acceptance_ok": bool(acceptance_ok), "summary": summary,
            "output_path": str(output_path or summary.get("output_path") or ""), "error": error_msg}
    last_err = None
    for i in range(8):
        try:
            r = bridge_remote_cli("--bridge-complete", tid, input_bytes=json.dumps(body, ensure_ascii=False, default=str).encode("utf-8"), timeout=90)
            if r.get("accepted") is False:
                with open(ERR_LOG, "a", encoding="utf-8") as f:
                    f.write(f"\n{utc_now()} STALE_RECEIPT_REJECTED_BY_SERVER task={tid} resp={json.dumps(r, ensure_ascii=False)}\n")
                return r
            return r
        except Exception as e:
            last_err = e
            time.sleep(min(120, 10 * (2 ** i)))
    raise RuntimeError(f"bridge result delivery failed after 8 retries: {last_err}")


# ---------------- Formal unified promotion (module PM.promote only) ----------------

def promote_staging_via_unified_module(pointer: dict, token_path: Path | None = None, target_dir: Path | None = None) -> dict:
    PM, VER = _load_pm_ver()
    token_path = Path(token_path or APPROVAL_TOKEN_PATH)
    target = Path(target_dir or (ROOT / "deliverables")).resolve()
    stage_deliv = Path(pointer.get("stage_deliverables") or (Path(pointer["stage_dir"]) / "deliverables")).resolve()

    if not stage_deliv.is_dir():
        return {"status": "FAILED_PERMANENT", "promotion_performed": False, "error": f"staging deliverables missing: {stage_deliv}"}
    if target == stage_deliv or target in stage_deliv.parents or stage_deliv in target.parents:
        return {"status": "FAILED_PERMANENT", "promotion_performed": False, "error": "target and staging paths overlap"}
    if target != (ROOT / "deliverables").resolve() and str(target).startswith(str(ROOT.resolve()) + "\\deliverables"):
        return {"status": "FAILED_PERMANENT", "promotion_performed": False, "error": "unsafe target path"}

    # 1. Responsible approval file required first
    if not token_path.is_file():
        return {"status": "WAITING_APPROVAL", "promotion_performed": False, "reason": "approval_token_file_absent", "target_tree_sha256_current": PM.compute_target_tree_sha256(target)}
    try:
        tok = json.loads(token_path.read_text(encoding="utf-8"))
    except Exception as e:
        return {"status": "FAILED_PERMANENT", "promotion_performed": False, "error": f"approval_token_unparseable:{e}"}
    if tok.get("approved") is not True or not str(tok.get("approver") or "").strip():
        return {"status": "WAITING_APPROVAL", "promotion_performed": False, "reason": "approval_token_approved_not_true_or_missing_approver"}

    # 2. ALL quality gates MUST pass even if approval token exists
    if pointer.get("all_acceptance_gates_pass") is not True:
        return {"status": "FAILED_PERMANENT", "promotion_performed": False, "error": "staging_pointer_all_acceptance_gates_pass_not_true_refuse_even_with_token"}
    try:
        PM.validate_staging(stage_deliv)  # watermark check + full VER.run_full_acceptance strict True
    except Exception as e:
        return {"status": "FAILED_PERMANENT", "promotion_performed": False, "error": f"staging_validation_QA_gate_failed_refuse_even_with_token:{type(e).__name__}:{str(e)[:300]}"}

    csv_path = stage_deliv / "交付文件清单与SHA256.csv"
    actual_csv_sha = PM.sha256_file(csv_path)
    actual_target_sha = PM.compute_target_tree_sha256(target)

    # Approval token hash bindings
    if str(tok.get("approved_staging_manifest_sha256") or "").lower() != actual_csv_sha:
        return {"status": "FAILED_PERMANENT", "promotion_performed": False, "error": "approval_staging_manifest_sha256_mismatch_actual_csv"}

    # Idempotent duplicate call: target already exact mirror of approved staging manifest file set
    st_man_rows = list(csv.DictReader(open(csv_path, encoding="utf-8-sig", newline="")))
    expected_rels = sorted({r["相对路径"].replace("\\", "/") for r in st_man_rows} | {"交付文件清单与SHA256.csv"})
    tg_files = sorted(p.relative_to(target).as_posix() for p in target.rglob("*") if p.is_file()) if target.is_dir() else []
    target_matches_stage = (tg_files == expected_rels and all(PM.sha256_file(target / rel) == PM.sha256_file(stage_deliv / rel) for rel in expected_rels))
    if target_matches_stage:
        return {
            "status": "SUCCEEDED", "promotion_performed": False, "already_promoted_identical": True,
            "promotion_executed_via_unified_module": True, "post_swap_acceptance_all_pass": True,
            "target_tree_sha256": actual_target_sha, "reason": "target_already_exact_identical_to_approved_staging_idempotent_noop",
        }

    if str(tok.get("expected_target_tree_sha256") or "").lower() != actual_target_sha:
        return {"status": "FAILED_PERMANENT", "promotion_performed": False, "error": "expected_target_tree_sha256_mismatch_target_changed_since_approval"}

    runtime_base = STAGING_ROOT / "promotion_runtime" / f"run_{uuid.uuid4().hex[:12]}"
    runtime_base.mkdir(parents=True, exist_ok=False)
    bdir = runtime_base / "backup_full_copy"
    rout = runtime_base / "promotion_report.json"
    try:
        res = PM.promote(
            stage_deliv, target, bdir, rout, execute=True, allow_real_target=(target == (ROOT / "deliverables").resolve()),
            real_target_expected=str((ROOT / "deliverables").resolve()),
            approved_staging_manifest_sha256=actual_csv_sha, expected_target_tree_sha256=actual_target_sha,
        )
    except Exception as e:
        # If journal shows interruption mid-swap, invoke module crash recovery and verify target tree hash restored
        jp = runtime_base / "promotion_journal.json"
        rec_info = None
        if jp.is_file():
            try:
                j = json.loads(jp.read_text(encoding="utf-8"))
                if (j.get("state") or j.get("step")) in PM.UNFINISHED_JOURNAL_STATES:
                    rec_info = PM.recover_interrupted_promotion(target, jp)
            except Exception as re:
                rec_info = {"recovery_error": str(re)[:200]}
        post_tg_sha = PM.compute_target_tree_sha256(target) if target.is_dir() else None
        return {
            "status": "FAILED_PERMANENT", "promotion_performed": False,
            "error": f"unified_promote_failed_or_rolled_back:{type(e).__name__}:{str(e)[:350]}",
            "crash_recovery_attempted": rec_info, "target_tree_matches_pre_after_rollback": post_tg_sha == actual_target_sha,
        }

    post_tg_sha = PM.compute_target_tree_sha256(target)
    return {
        "status": "SUCCEEDED" if res.get("post_swap_acceptance_all_pass") is True else "FAILED_PERMANENT",
        "promotion_performed": True,
        "promotion_executed_via_unified_module": True,
        "post_swap_acceptance_all_pass": res.get("post_swap_acceptance_all_pass") is True,
        "pre_swap_acceptance_all_pass": res.get("pre_swap_acceptance_all_pass") is True,
        "backup_copy_dir": res.get("backup_copy_dir"),
        "previous_target_retained_dir": res.get("previous_target_retained_at_for_manual_review"),
        "target_tree_sha256_before": actual_target_sha, "target_tree_sha256_after": post_tg_sha,
        "approved_staging_manifest_sha256": actual_csv_sha,
        "promotion_report_json": str(rout),
    }


# ---------------- Handlers ----------------

def h_tencent_publish_closure_verify(task):
    tid = task["task_id"]
    payload = task.get("payload") or {}
    pub_ids = payload.get("published_wave_ids") or []

    # 1. Compute AutoDL-side expected published message_id multiset hash & wave set from chain
    ad_exp_py = r'''
import json, hashlib
from pathlib import Path
import pandas as pd
ch = json.loads(Path("/root/autodl-tmp/p10_offline_work/p10_waves/chain_state.json").read_text())
mids = []
for w in ch.get("tencent_published_waves", []):
    df = pd.read_parquet(w["published_rows_parquet"], columns=["message_id"])
    mids.extend(str(x) for x in df["message_id"].tolist())
sids = sorted(set(mids))
md5s = hashlib.md5("|".join(sids).encode("utf-8")).hexdigest() if sids else ""
tax = json.loads(Path("/root/autodl-tmp/p93_persistent/phase9_final_snapshot_20261223T181727Z/phase10_input/taxonomy_active_labels.json").read_text(encoding="utf-8"))
print("ADEXP" + json.dumps({"n_unique_published_mids": len(sids), "n_total_rows_in_published_parquets": len(mids), "published_mids_md5": md5s, "wave_ids": [w["wave_id"] for w in ch.get("tencent_published_waves", [])], "chain_stat": ch.get("last_live_stat_rows"), "l1_ids": tax["l1_ids"], "l2_active_ids": tax["l2_active_ids"], "l2_to_l1": tax["l2_to_l1"]}, ensure_ascii=False))
'''
    pa = ssh_auto(f"{PY_REMOTE} -s -", input_bytes=ad_exp_py.encode("utf-8"), timeout=90)
    if pa.returncode != 0 or "ADEXP" not in pa.stdout.decode("utf-8", "replace"):
        return "FAILED", False, {"error": "autodl_expected_published_set_query_failed"}, None
    ad_e = json.loads(pa.stdout.decode("utf-8", "replace").split("ADEXP", 1)[1].strip().splitlines()[0])
    lease_refresh(tid, task.get("claim_token") or "")

    values_l2 = ",".join(f"('{str(k).replace(chr(39), '')}','{str(v).replace(chr(39), '')}')" for k, v in ad_e["l2_to_l1"].items())
    l1_in_sql = ",".join(f"'{x}'" for x in ad_e["l1_ids"])
    latest_wid = max(int(x) for x in (ad_e["wave_ids"] or pub_ids or [0]))
    latest_rel_tag = "p10-incr-b2" if latest_wid == 2 else (f"p10-incr-wave{latest_wid}")

    tc_script = r'''
import json, subprocess, base64, urllib.request, time
def psql_scalar(sql):
    b64 = base64.b64encode(sql.encode()).decode()
    r = subprocess.run(["python3", "/home/ubuntu/rads/p10_deploy/pg_scalar_stdin.py", b64], capture_output=True, text=True, timeout=120)
    return r.stdout.strip(), r.returncode

pg_t1 = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
out_rel, _ = psql_scalar("SELECT release_id, COUNT(*) FROM p10_incr.research_identity WHERE release_id LIKE 'p10-incr%' GROUP BY release_id ORDER BY release_id")
by_rel = {}
for ln in out_rel.splitlines():
    if "|" in ln:
        k, v = ln.rsplit("|", 1); by_rel[k.strip()] = int(v)
pg_inc_total = sum(by_rel.values())

q_mid = "SELECT COUNT(*), COUNT(DISTINCT message_id), md5(COALESCE(string_agg(message_id, '|' ORDER BY message_id), '')) FROM p10_incr.research_identity WHERE release_id LIKE 'p10-incr%'"
out_mid, _ = psql_scalar(q_mid)
mid_parts = out_mid.split("|")
mid_cnt, mid_dist, mid_md5 = int(mid_parts[0]), int(mid_parts[1]), mid_parts[2]

anti_sql = "SELECT (SELECT count(*) FROM p10_incr.research_identity r LEFT JOIN p10_incr.research_identity_labels_phase83 l ON l.message_id=r.message_id WHERE r.release_id LIKE 'p10-incr%' AND l.message_id IS NULL), (SELECT count(*) FROM p10_incr.research_identity_labels_phase83 l LEFT JOIN p10_incr.research_identity r ON r.message_id=l.message_id WHERE r.message_id IS NULL), (SELECT count(*) FROM p10_incr.research_identity r LEFT JOIN p10_incr.search_document d ON d.message_id=r.message_id WHERE r.release_id LIKE 'p10-incr%' AND (d.message_id IS NULL OR d.tsv IS NULL)), (SELECT count(*) FROM p10_incr.research_identity r LEFT JOIN p10_incr.search_document_index_phase83 i ON i.message_id=r.message_id WHERE r.release_id LIKE 'p10-incr%' AND i.message_id IS NULL), (SELECT count(*) FROM p10_incr.research_identity WHERE release_id LIKE 'p10-incr%' AND NOT (statistics_eligible AND data_quality_status='ok' AND privacy_review_status='ok')), (SELECT count(*) FROM p10_incr.research_identity r JOIN p10_incr.research_identity_labels_phase83 l USING(message_id) WHERE r.release_id LIKE 'p10-incr%' AND (l.v3_topic_l2_id IS NULL OR l.v3_status<>'ok' OR l.v3_topic_l2_id IN ('T149','T022','T028')))"
o_anti, _ = psql_scalar(anti_sql)
anti_vals = [int(x) for x in o_anti.split("|")] if o_anti.count("|")==5 else [-1]*6

L1_IN = "__L1_IN__"
L2_VALUES = "__L2_VALUES__"
tax_sql = f"SELECT count(*) FROM p10_incr.research_identity r JOIN p10_incr.research_identity_labels_phase83 l USING(message_id) LEFT JOIN (VALUES {L2_VALUES}) m(l2,l1) ON m.l2=l.v3_topic_l2_id WHERE r.release_id LIKE 'p10-incr%' AND (m.l2 IS NULL OR m.l1 IS NULL OR m.l1<>l.v3_topic_l1_id OR l.v3_topic_l1_id NOT IN ({L1_IN}))"
o_tax, _ = psql_scalar(tax_sql)
invalid_tax_rows = int(o_tax or -1)

o_doc, _ = psql_scalar("SELECT (SELECT count(*) FROM p10_incr.search_document), (SELECT count(*) FROM p10_incr.search_document_index_phase83), (SELECT search_documents FROM p10_incr.search_coverage_phase83 WHERE id=1), (SELECT documents_with_tsv FROM p10_incr.search_coverage_phase83 WHERE id=1)")
doc_idx_cov = [int(x) for x in o_doc.strip().split("|")] if o_doc.count("|")==3 else []

# Pick 3 target new published rows and derive 4 CJK lexemes each from their indexed tsvector for exact hit verification
lex_sql = "WITH target AS (SELECT d.message_id, d.reporting_city_id, d.tsv FROM p10_incr.search_document d JOIN p10_incr.research_identity r USING(message_id) WHERE r.release_id='__LATEST_REL__' ORDER BY d.message_id DESC LIMIT 6) SELECT message_id, reporting_city_id, (SELECT string_agg(lex, ' ') FROM (SELECT lex FROM unnest(tsvector_to_array(tsv)) lex WHERE length(lex) BETWEEN 2 AND 4 AND lex ~ '^[一-鿿]{2,4}$' LIMIT 4) z) FROM target"
o_lex, _ = psql_scalar(lex_sql)
lex_rows = []
for ln in o_lex.splitlines():
    parts = ln.split("|")
    if len(parts) == 3 and parts[2]:
        lex_rows.append((parts[0], parts[1], parts[2]))

def getj(path):
    r = urllib.request.urlopen("http://127.0.0.1:8082" + path, timeout=25)
    return r.status, json.loads(r.read().decode())
s_stat, j_stat = getj("/api/v1/statistics/national")
stat_rows = j_stat["data"]["overview"]["current_identity_rows"]
s_cov, j_cov = getj("/api/v1/search/coverage")
cov_status = ((j_cov.get("data") or {}).get("status"))

fulltext_exact = []
for mid_target, cid_t, kw in lex_rows[:4]:
    body = {"mode": "fulltext", "keyword": kw, "filters": {"reporting_city_id": cid_t}, "limit": 20}
    try:
        req = urllib.request.Request("http://127.0.0.1:8082/api/v1/search/query", data=json.dumps(body).encode("utf-8"), headers={"Content-Type":"application/json"})
        with urllib.request.urlopen(req, timeout=30) as rr:
            fj = json.loads(rr.read().decode("utf-8"))
            d = fj.get("data") if isinstance(fj.get("data"), dict) else fj
            hits = [x.get("message_id") for x in ((d or {}).get("results") or [])]
            fulltext_exact.append({"target_message_id": mid_target, "keyword_lexemes": kw, "http": rr.status, "hit_count_returned": len(hits), "target_message_id_found_exact": mid_target in hits})
    except Exception as e:
        fulltext_exact.append({"target_message_id": mid_target, "http": -1, "target_message_id_found_exact": False, "error": str(e)[:120]})

pg_t2 = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
def inspect(name, fmt):
    return subprocess.run(["sudo","-n","docker","inspect","--format",fmt,name], capture_output=True, text=True, timeout=30).stdout.strip()
web_id = inspect("ra-app-web", "{{.Id}}")
web_image = inspect("ra-app-web", "{{.Image}}")
web_started = inspect("ra-app-web", "{{.State.StartedAt}}")
backend_id = inspect("ra-app-backend", "{{.Id}}")
backend_started = inspect("ra-app-backend", "{{.State.StartedAt}}")
ms = json.loads(subprocess.run(["sudo","-n","docker","inspect","ra-app-data"], capture_output=True, text=True, check=True).stdout)[0]["Mounts"]
src = next((m["Source"] for m in ms if m["Destination"]=="/srv/rads/candidate"), None)
idx_sha = subprocess.run(["sudo","-n","docker","exec","ra-app-web","sha256sum","/usr/share/nginx/html/index.html"], capture_output=True, text=True, check=True).stdout.split()[0]
tree_out = subprocess.run(["sudo","-n","docker","exec","ra-app-web","sh","-c","find /usr/share/nginx/html -type f | sort | xargs sha256sum | sha256sum && find /usr/share/nginx/html -type f | wc -l"], capture_output=True, text=True, check=True).stdout.strip().splitlines()
static_tree_sha = tree_out[0].split()[0]
static_cnt = int(tree_out[1])

out = {
  "pg_query_window_utc": [pg_t1, pg_t2], "by_release_id": by_rel, "pg_increment_total": pg_inc_total,
  "pg_mid_cnt": mid_cnt, "pg_mid_distinct": mid_dist, "pg_mid_md5": mid_md5,
  "anti_join_six_counts": anti_vals, "invalid_taxonomy_mapping_rows": invalid_tax_rows,
  "search_doc_idx_cov_counts": doc_idx_cov, "search_coverage_status": cov_status,
  "live_current_identity_rows": stat_rows, "fulltext_exact_new_record_checks": fulltext_exact,
  "web_id": web_id, "web_image": web_image, "web_started": web_started, "backend_id": backend_id, "backend_started": backend_started,
  "data_mount_src": src, "web_index_sha256": idx_sha, "web_static_tree_sha256": static_tree_sha, "web_static_file_count": static_cnt,
}
print("TCPROBE " + json.dumps(out, ensure_ascii=False))
'''
    tc_script = (tc_script.replace("__L1_IN__", l1_in_sql).replace("__L2_VALUES__", values_l2).replace("__LATEST_REL__", latest_rel_tag))
    p = ssh_tc("python3 -", input_bytes=tc_script.encode("utf-8"), timeout=200)
    lease_refresh(tid, task.get("claim_token") or "")
    if p.returncode != 0 or "TCPROBE" not in p.stdout.decode("utf-8", "replace"):
        return "FAILED", False, {"error": p.stderr.decode("utf-8", "replace")[-400:]}, None
    d = json.loads(p.stdout.decode("utf-8", "replace").split("TCPROBE", 1)[1].strip().splitlines()[0])

    pg_matches_8082 = (int(d["live_current_identity_rows"]) == 4558403 + int(d["pg_increment_total"])
                       and (payload.get("expected_chain_last_live_stat_rows") is None or int(d["live_current_identity_rows"]) == int(payload["expected_chain_last_live_stat_rows"])))
    containers_ok = (
        d["web_id"] == EXPECTED_WEB_ID and d["backend_id"] == EXPECTED_BACKEND_ID and d["web_index_sha256"] == EXPECTED_WEB_INDEX_SHA256
        and d["web_image"] == EXPECTED_WEB_IMAGE and d["web_static_tree_sha256"] == EXPECTED_WEB_STATIC_TREE_SHA256
        and int(d["web_static_file_count"]) == EXPECTED_WEB_STATIC_FILE_COUNT
        and str(d["web_started"]).startswith(EXPECTED_WEB_STARTED_PREFIX) and str(d["backend_started"]).startswith(EXPECTED_BACKEND_STARTED_PREFIX)
    )
    anti_all_zero = all(v == 0 for v in d["anti_join_six_counts"])
    mid_set_exact = (int(d["pg_mid_cnt"]) == int(ad_e["n_unique_published_mids"]) and int(d["pg_mid_distinct"]) == int(ad_e["n_unique_published_mids"])
                     and d["pg_mid_md5"] == ad_e["published_mids_md5"])
    doc_cov_ok = len(d["search_doc_idx_cov_counts"]) == 4 and len(set(d["search_doc_idx_cov_counts"])) == 1 and d["search_doc_idx_cov_counts"][0] > 0 and d["search_coverage_status"] == "READY"
    ft_checks = d["fulltext_exact_new_record_checks"]
    ft_exact_ok = len(ft_checks) >= 1 and all(c["target_message_id_found_exact"] for c in ft_checks)
    tax_ok = int(d["invalid_taxonomy_mapping_rows"]) == 0

    pub_state_p = ROOT / "_workspaces" / "p10_waves_local" / "publisher_state.json"
    pub_st = json.loads(pub_state_p.read_text(encoding="utf-8")) if pub_state_p.exists() else {}
    mount_match_pub = (pub_st.get("expected_data_mount_src") == d["data_mount_src"]) if pub_st else None

    acc_ok = bool(pg_matches_8082 and containers_ok and anti_all_zero and mid_set_exact and doc_cov_ok and ft_exact_ok and tax_ok)
    out_ev = {
        "verified_at_utc": utc_now(), "task_id": tid, "ad_expected_set_brief": {k: ad_e[k] for k in ("n_unique_published_mids", "published_mids_md5", "wave_ids", "chain_stat")},
        "checks": {"pg_matches_8082": pg_matches_8082, "containers_and_79_static_files_ok": containers_ok, "six_anti_join_counts_all_zero": anti_all_zero,
                   "message_id_full_set_md5_exact": mid_set_exact, "doc_idx_cov_ready_consistent": doc_cov_ok,
                   "new_records_exact_fulltext_hit_all_pass": ft_exact_ok, "taxonomy_l1_l2_parent_mapping_all_valid": tax_ok,
                   "publisher_expected_mount_matches_live": mount_match_pub},
        "raw": d, "acceptance_ok": acc_ok,
    }
    ev_p = OUT_LEDGER / f"PublishClosure_Verify_{utc_now().replace(':','').replace('-','')}_{tid[:6]}.json"
    atomic_json(ev_p, out_ev)
    summary = {
        "pg_increment_matches_8082": pg_matches_8082, "containers_baseline_ok": containers_ok,
        "pg_increment_total": d["pg_increment_total"], "live_current_identity_rows": d["live_current_identity_rows"],
        "message_id_full_set_md5_exact": mid_set_exact, "anti_join_six_counts": d["anti_join_six_counts"],
        "invalid_taxonomy_mapping_rows": d["invalid_taxonomy_mapping_rows"],
        "web_static_tree_sha256": d["web_static_tree_sha256"], "web_static_file_count": d["web_static_file_count"],
        "new_record_fulltext_exact_checks": ft_checks, "data_mount_src": d["data_mount_src"],
        "pg_query_window_utc": d["pg_query_window_utc"], "output_path": str(ev_p),
        "acceptance_failed_reason": None if acc_ok else "closure_check_failed_see_local_evidence_json",
    }
    return ("SUCCEEDED" if acc_ok else "FAILED"), acc_ok, summary, ev_p


def _check_72h_matured_content(d, verifier_result=None, now_epoch=None):
    """Strict local cross-check; never trusts non-empty JSON, mtime or generic pass field."""
    now_ep = float(now_epoch if now_epoch is not None else time.time())
    if not isinstance(d, dict) or not d:
        return False
    a_ep, e_ep, au_ep = epoch_utc(d["anchor_utc"]) if d.get("anchor_utc") else None, epoch_utc(d["matures_at_utc"]) if d.get("matures_at_utc") else None, epoch_utc(d["audit_utc"]) if d.get("audit_utc") else None
    if a_ep is None or e_ep is None or au_ep is None:
        return False
    if abs(a_ep - epoch_utc("2026-12-26T08:36:00Z")) > 1 or abs(e_ep - epoch_utc("2026-12-29T08:36:00Z")) > 1:
        return False
    if abs((e_ep - a_ep) - 72 * 3600) > 1 or now_ep < e_ep or au_ep < e_ep:
        return False
    if d.get("label") != "NEW_16WORKER_CONCURRENCY_72H" or d.get("matured") is not True or d.get("metric_status") != "MATURED_FULL_72H_NEW_CONCURRENCY_WINDOW":
        return False
    if verifier_result is not None:
        return bool(verifier_result.get("observation_window_matured") is True and verifier_result.get("metrics_acceptance_pass") is True)
    return True


def h_72h_local_pull_and_sha256(task):
    tid = task["task_id"]
    tok = task.get("claim_token") or ""
    rpath = "/ssd/rads_phase91/online_crawl/p10_maturity_windows/P10_72H_NEW_CONC_MATURITY.json"
    ver_out_remote = f"/root/autodl-tmp/p10_offline_work/p10_orchestrator/strict_verify_72h_{tid}_{int(time.time())}.json"
    vcmd = f"{PY_REMOTE} -s {VERIFIER_REMOTE} --out-json {ver_out_remote} >/dev/null 2>&1; cat {ver_out_remote}"
    vr = ssh_auto(vcmd, timeout=180)
    lease_refresh(tid, tok)
    out_v = vr.stdout.decode("utf-8", "replace").strip()
    if not out_v.startswith("{"):
        return "FAILED", False, {"sha256_verified": False, "observation_window_matured": False, "metrics_acceptance_pass": False, "error": f"strict verifier output missing: {out_v[-200:]}"}, None
    ver = json.loads(out_v)
    ver_sha = ver.get("file_sha256")

    cat = ssh_auto(f"cat {rpath}", timeout=60) if ver_sha else None
    raw = cat.stdout if cat and cat.returncode == 0 else b""
    local_sha = sha256_bytes(raw) if raw else None
    sha_ok = bool(ver_sha and local_sha and local_sha == ver_sha)

    dest_dir = ROOT / "outputs" / "post_round2_expansion_20261226"
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / "P10_72H_NEW_CONC_MATURITY_verified_by_orchestrator.json"
    d_local = None
    if raw:
        d_local = json.loads(raw.decode("utf-8"))
        tmp = dest.with_suffix(".json.tmp_orch")
        tmp.write_bytes(raw)
        os.replace(tmp, dest)
        assert sha256_file(dest) == local_sha

    now_ep = time.time()
    local_content_ok = _check_72h_matured_content(d_local, ver, now_epoch=now_ep) if d_local is not None else False
    win_m = bool(ver.get("observation_window_matured") is True and local_content_ok)
    met_p = bool(ver.get("metrics_acceptance_pass") is True and local_content_ok)
    puller_ok_combined = sha_ok and win_m and met_p

    # Redundancy reconciliation with independent puller (never overwrite puller receipt; fill puller target only if missing & puller finished)
    receipt_p = dest_dir / "P10_72H_PULL_RECEIPT.json"
    puller_receipt_state = None
    if receipt_p.is_file():
        try:
            receipt_p_doc = json.loads(receipt_p.read_text(encoding="utf-8"))
            puller_receipt_state = receipt_p_doc.get("state") or receipt_p_doc.get("status")
        except Exception:
            puller_receipt_state = "unparseable"
    puller_dest = dest_dir / "P10_72H_NEW_CONC_MATURITY.json"
    puller_copy_sha = sha256_file(puller_dest) if puller_dest.is_file() else None
    puller_file_matches = (puller_copy_sha == ver_sha) if puller_copy_sha and ver_sha else None
    reconciled_puller_file = False
    if puller_dest.is_file() is False and puller_ok_combined and puller_receipt_state in (None, "GAVE_UP_AFTER_9_ATTEMPTS", "SHA256_MISMATCH"):
        # Only write if puller process no longer running
        ps_q = subprocess.run(["powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Process -Filter \"Name like 'python%'\" | Where-Object { $_.CommandLine -match 'pull_72h_once.py' } | Measure-Object).Count"], capture_output=True, creationflags=NO_WIN)
        alive_n = int((ps_q.stdout.decode("utf-8", "replace").strip() or "0").splitlines()[0] or "0")
        if alive_n == 0:
            tmp2 = puller_dest.with_suffix(".json.tmp_reconcile")
            tmp2.write_bytes(raw)
            os.replace(tmp2, puller_dest)
            reconciled_puller_file = (sha256_file(puller_dest) == ver_sha)
            puller_file_matches = reconciled_puller_file

    ev_p = OUT_LEDGER / f"P10_72H_Strict_Window_And_Metrics_Verification_{int(now_ep)}.json"
    summary = {
        "sha256_verified": sha_ok, "observation_window_matured": win_m, "window_matured": win_m,
        "metrics_acceptance_pass": met_p, "overall_both_window_and_metrics_pass": puller_ok_combined,
        "remote_sha256": ver_sha, "local_sha256": local_sha,
        "local_verified_copy_path": str(dest), "remote_file_sha256_verified_binding": (local_sha == ver_sha if ver_sha else False),
        "window_integrity_errors": ver.get("window_integrity_errors"), "metric_acceptance_errors": ver.get("metric_acceptance_errors"),
        "window_details": ver.get("window_details"), "concurrency_details": ver.get("concurrency_details"), "ledger_details": ver.get("ledger_details"),
        "independent_puller_receipt_state": puller_receipt_state, "independent_puller_copy_sha_matches": puller_file_matches,
        "puller_file_reconciled_from_verified_bytes": reconciled_puller_file, "receipt_overwritten": False,
        "output_path": str(ev_p), "verified_at_utc": utc_now(),
    }
    atomic_json(ev_p, summary)
    return ("SUCCEEDED" if puller_ok_combined else "FAILED"), puller_ok_combined, summary, ev_p


# ---------------- Full-page PDF and Excel readback QA ----------------

def full_pdf_visual_and_layout_qa(stage_deliv: Path, qa_dir: Path) -> dict:
    import fitz
    PM, VER = _load_pm_ver()
    pdf_dir = stage_deliv / "PDF版报告"
    render_root = qa_dir / "pdf_full_renders_all_pages"
    render_root.mkdir(parents=True, exist_ok=True)
    results = []
    all_ok = True
    for stem in VER.FORMAL_REPORT_STEMS:
        pp = pdf_dir / f"{stem}.pdf"
        entry = {"file": str(pp), "exists": pp.is_file(), "page_count": 0, "pages_rendered": 0, "blank_pages": [],
                 "replacement_char_pages": [], "font_missing_pages": [], "page_number_mismatches": [],
                 "page_number_sequence_monotonic": True, "margin_overflow_pages": [], "size_inconsistent_pages": [],
                 "title_match": False, "chapters_8_present": None}
        if not pp.is_file():
            entry["error"] = "pdf_missing"
            results.append(entry); all_ok = False; continue
        doc = fitz.open(str(pp))
        entry["page_count"] = int(doc.page_count)
        w0, h0 = (float(doc[0].rect.width), float(doc[0].rect.height)) if len(doc) else (595, 842)
        full_txt_norm = ""
        last_pnum = 0
        for i in range(len(doc)):
            pg = doc[i]
            txt = pg.get_text("text")
            norm_t = re.sub(r"\s+", "", txt)
            full_txt_norm += norm_t
            pix = pg.get_pixmap(dpi=96)
            pix.save(str(render_root / f"{stem[:12]}_p{i+1:03d}.png"))
            entry["pages_rendered"] += 1
            samp = pix.samples
            nonwhite = sum(1 for b in samp if b < 245) / max(1, len(samp))
            if nonwhite < 0.003 and len(norm_t) < 5:
                entry["blank_pages"].append(i + 1)
            if "\ufffd" in txt or "□" * 4 in txt:
                entry["replacement_char_pages"].append(i + 1)
            if len(pg.get_fonts()) == 0:
                entry["font_missing_pages"].append(i + 1)
            if abs(float(pg.rect.width) - w0) > 3 or abs(float(pg.rect.height) - h0) > 3:
                entry["size_inconsistent_pages"].append(i + 1)
            # Margin overflow: text spans extending well outside page rect (clipping risk)
            ov = 0
            for b in pg.get_text("blocks"):
                if b[0] < -5 or b[1] < -5 or b[2] > pg.rect.width + 5 or b[3] > pg.rect.height + 5:
                    ov += 1
            if ov:
                entry["margin_overflow_pages"].append(i + 1)
            m = re.search(r"第\s*(\d+)\s*页", txt[:120])
            if m:
                pn = int(m.group(1))
                if pn != i + 1 or pn <= last_pnum:
                    entry["page_number_mismatches"].append({"page_index": i + 1, "found_page_num": pn})
                last_pnum = pn
            elif i > 0:
                entry["page_number_sequence_monotonic"] = False
        doc.close()
        title_key = stem[:12]
        entry["title_match"] = (title_key in full_txt_norm)
        if stem.startswith("全国居民政策诉求"):
            chs = ["核心发现", "全国数据覆盖情况", "城市样本规模", "数据质量异常", "公开机制", "典型异常", "对研究结论的影响", "适用性"]
            entry["chapters_8_present"] = all(c in full_txt_norm for c in chs)
        f_ok = (
            entry["page_count"] > 0 and entry["pages_rendered"] == entry["page_count"]
            and not entry["blank_pages"] and not entry["replacement_char_pages"] and not entry["font_missing_pages"]
            and not entry["page_number_mismatches"] and entry["page_number_sequence_monotonic"]
            and not entry["margin_overflow_pages"] and not entry["size_inconsistent_pages"]
            and entry["title_match"] and (entry["chapters_8_present"] is not False)
        )
        entry["file_full_pdf_qa_pass"] = f_ok
        all_ok = all_ok and f_ok
        results.append(entry)
    return {"pdf_full_qa_pass": all_ok, "pdfs_checked": len(results), "all_pages_png_rendered_dir": str(render_root), "per_pdf": results}


def excel_readback_qa(stage_deliv: Path, qa_dir: Path) -> dict:
    import openpyxl
    xlsx_files = sorted(stage_deliv.glob("*.xlsx"))
    per_wb, all_ok = [], (len(xlsx_files) == 7)
    for xp in xlsx_files:
        wb_f = openpyxl.load_workbook(str(xp), data_only=False, read_only=False)
        wb_v = openpyxl.load_workbook(str(xp), data_only=True, read_only=True)
        names = wb_f.sheetnames
        entry = {"file": xp.name, "sheets": names, "n_sheets": len(names), "formula_count": 0, "formula_error_values": [], "json_like_cells": [], "sheet_header_missing": [], "row_counts": {}}
        for sn in names:
            wsf = wb_f[sn]
            wsv = wb_v[sn]
            entry["row_counts"][sn] = int(wsv.max_row or 0)
            hdr = next(wsv.iter_rows(min_row=1, max_row=1, values_only=True), None)
            if not hdr or not any(c is not None and str(c).strip() for c in hdr):
                entry["sheet_header_missing"].append(sn)
            max_scan_r = min(int(wsv.max_row or 0), 2000)
            for rf, rv in zip(wsf.iter_rows(min_row=2, max_row=max_scan_r), wsv.iter_rows(min_row=2, max_row=max_scan_r, values_only=True)):
                for cf, vv in zip(rf, rv):
                    if isinstance(cf.value, str) and cf.value.startswith("="):
                        entry["formula_count"] += 1
                    if isinstance(vv, str) and vv.strip() in ("#REF!", "#DIV/0!", "#VALUE!", "#NAME?", "#N/A"):
                        if len(entry["formula_error_values"]) < 20:
                            entry["formula_error_values"].append(f"{sn}!{vv}")
                    if isinstance(vv, str):
                        s = vv.strip()
                        if len(s) > 40 and s.startswith("{") and s.endswith("}"):
                            if len(entry["json_like_cells"]) < 20:
                                entry["json_like_cells"].append(f"{sn}!r{cf.row}")
        wb_f.close(); wb_v.close()
        entry["expected_core15_exact"] = (entry["file"].endswith("_研究附表_15张工作表.xlsx"))
        core_ok = (names == EXPECTED_CORE15) if entry["expected_core15_exact"] else True
        entry["core15_order_ok"] = core_ok
        if entry["expected_core15_exact"]:
            entry["core15_ok"] = core_ok
        # SUPP workbook >=46 unique sheets + four methods 11 sheets
        if "补充研究附表" in entry["file"]:
            entry["supp_ge46_and_four_method_ok"] = (len(names) >= 46 and len(set(names)) == len(names) and all(s in names for s in FOUR_METHOD_SHEET_NAMES))
        else:
            entry["supp_ge46_and_four_method_ok"] = True
        entry["low_row_sheets_info_only"] = {k: v for k, v in entry["row_counts"].items() if v <= 1}
        wb_ok = (core_ok and entry["supp_ge46_and_four_method_ok"] and not entry["formula_error_values"] and not entry["sheet_header_missing"])
        entry["workbook_readback_ok"] = wb_ok
        all_ok = all_ok and wb_ok
        per_wb.append(entry)
    out = {"excel_readback_pass": all_ok, "xlsx_root_count": len(xlsx_files), "per_workbook": per_wb}
    atomic_json(qa_dir / "orchestrator_excel_readback_qa.json", out)
    return out


# ---------------- Formal build and promotion handlers (strictly separated) ----------------

def _freeze_state_snapshot():
    """Read publisher status, AutoDL chain pending queue and Tencent live stat rows for consistent freeze binding."""
    v11_online = None
    try:
        v11_py = "import json,urllib.request; r=json.loads(urllib.request.urlopen('http://127.0.0.1:8082/api/v1/city-profile/overview',timeout=15).read().decode()); print(json.dumps({'mv': (r.get('data') or {}).get('master_version')}, ensure_ascii=False))"
        vr = ssh_tc("python3 -", input_bytes=v11_py.encode("utf-8"), timeout=40)
        v11_online = json.loads(vr.stdout.decode("utf-8", "replace").strip().splitlines()[-1]).get("mv")
    except Exception:
        v11_online = None
    pub_st_p = ROOT / "_workspaces" / "p10_waves_local" / "publisher_status.json"
    pub_st = json.loads(pub_st_p.read_text(encoding="utf-8")) if pub_st_p.exists() else {}
    ch_py = "import json; from pathlib import Path; c=json.loads(Path('/root/autodl-tmp/p10_offline_work/p10_waves/chain_state.json').read_text()); print(json.dumps({'pending_q': len(c.get('pending_tencent_queue') or []), 'stat_rows': c.get('last_live_stat_rows'), 'wave_ids': [w['wave_id'] for w in c.get('tencent_published_waves', [])]}))"
    ca = ssh_auto(f"{PY_REMOTE} -s -", input_bytes=ch_py.encode("utf-8"), timeout=40)
    ch_info = json.loads(ca.stdout.decode().strip().splitlines()[-1]) if ca.returncode == 0 and ca.stdout.strip() else {}
    tc_py = "import json,urllib.request; n=json.loads(urllib.request.urlopen('http://127.0.0.1:8082/api/v1/statistics/national',timeout=15).read().decode()); print(json.dumps({'stat_rows': n['data']['overview']['current_identity_rows']}))"
    tc_r = ssh_tc("python3 -", input_bytes=tc_py.encode("utf-8"), timeout=40)
    tc_info = json.loads(tc_r.stdout.decode().strip().splitlines()[-1]) if tc_r.returncode == 0 and tc_r.stdout.strip() else {}
    return {"publisher_state": pub_st.get("state"), "chain_pending_queue_depth": ch_info.get("pending_q"), "chain_last_live_stat_rows": ch_info.get("stat_rows"),
            "chain_published_wave_ids": ch_info.get("wave_ids"), "tencent_live_stat_rows": tc_info.get("stat_rows"), "v11_master_version_online": v11_online, "v11_master_version_expected": "CITY-MASTER-V1-8fc3aadaaa6e", "v11_master_online_match": (v11_online == "CITY-MASTER-V1-8fc3aadaaa6e"), "captured_at_utc": utc_now()}


def h_1230_formal_report_build(task):
    """Formal build + full QA ONLY. Never attempts promotion. Returns WAITING_APPROVAL state on QA pass."""
    tid, tok = task["task_id"], task.get("claim_token") or ""
    PM, VER = _load_pm_ver()
    STAGING_ROOT.mkdir(parents=True, exist_ok=True)
    run_log_dir = STAGING_ROOT / f"logs_{tid[:8]}_{int(time.time())}"
    run_log_dir.mkdir(parents=True, exist_ok=True)

    # Coordinate freeze with active publish switching (wait up to 15 min for publisher idle + empty pending queue)
    t_w = time.time()
    freeze0 = _freeze_state_snapshot()
    while time.time() - t_w < 900:
        pub_idle = freeze0.get("publisher_state") in (None, "IDLE_NO_AWAITING_WAVE", "WAVE_FINISHED") and freeze0.get("chain_pending_queue_depth") == 0
        if pub_idle:
            break
        lease_refresh(tid, tok)
        time.sleep(30)
        freeze0 = _freeze_state_snapshot()
    # Bounded coordination: never block formal build indefinitely on pending queue; snapshot freezes immutable release_dir
    freeze_ready = (freeze0.get("tencent_live_stat_rows") is not None and freeze0.get("tencent_live_stat_rows") > 0)
    if not freeze_ready:
        return "FAILED", False, {"error": "freeze_coordination_window_expired_publish_still_busy", "freeze_snapshot": freeze0}, None

    # Refresh frozen-point online 2026 concentration snapshot into data_ref before pipeline mirrors it
    try:
        sys.path.insert(0, str(SCRIPTS))
        import compute_online_2026_representativeness as COR
        COR.build_snapshot(ROOT)
    except Exception as _ce:
        print(f"WARN concentration refresh before formal build failed: {_ce}", flush=True)

    stamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime())
    reuse_snap_arg = str((task.get("payload") or {}).get("reuse_snapshot_dir") or "").strip()
    stage_dir = STAGING_ROOT / f"stage_{tid[:8]}_{stamp}"
    before_sig = dir_signature(ROOT / "deliverables")

    if reuse_snap_arg:
        reuse_p = Path(reuse_snap_arg).resolve()
        stg_root_res = STAGING_ROOT.resolve()
        if stg_root_res not in reuse_p.parents or not reuse_p.is_dir() or not (reuse_p / "p10_unified_frozen_pack.json").is_file():
            return "FAILED_PERMANENT", False, {"error": f"invalid reuse_snapshot_dir outside staging_1230 or missing pack: {reuse_p}"}, None
        snap_dir = reuse_p
        pack_chk = snap_dir / "p10_unified_frozen_pack.json"
        side_p = Path(str(pack_chk) + ".sha256")
        if not side_p.is_file():
            return "FAILED_PERMANENT", False, {"error": "reused snapshot missing .sha256 sidecar"}, None
        exp_sha = side_p.read_text(encoding="utf-8").strip().split()[0].lower()
        if sha256_file(pack_chk) != exp_sha:
            return "FAILED_PERMANENT", False, {"error": "reused snapshot pack sha256 sidecar mismatch (snapshot modified)"}, None
        rc1, dur1 = 0, 0.0
        (run_log_dir / "pull_snapshot_reuse_note.txt").write_text(f"Reused verified immutable snapshot: {snap_dir}\npack_sha256: {exp_sha}\n", encoding="utf-8")
        # Stage dir name must be new/empty for assert_stage_isolation
        stage_dir = STAGING_ROOT / f"stage_{tid[:8]}_{int(time.time())}_reuse"
        before_sig = dir_signature(ROOT / "deliverables")
    else:
        stamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime())
        snap_dir = STAGING_ROOT / f"snapshot_{tid[:8]}_{stamp}"
        stage_dir = STAGING_ROOT / f"stage_{tid[:8]}_{stamp}"
        before_sig = dir_signature(ROOT / "deliverables")
        min_cut = "2026-12-29T16:00:00Z"  # 2026-12-30 00:00 Beijing
        cmd1 = [PULSE_PY, "-s", "-X", "utf8", str(SCRIPTS / "p10_1230_pull_snapshot_inputs.py"),
                "--out-dir", str(snap_dir), "--run-orchestrator", "--formal-day",
                "--min-pack-collected-after-utc", min_cut, "--min-pack-built-after-utc", min_cut]
        rc1, dur1 = run_popen_monitored(cmd1, run_log_dir / "pull_snapshot.log", 4500, tid, tok)
        if rc1 != 0:
            return "FAILED", False, {"stage1_pull_rc": rc1, "duration_s": dur1, "log_tail": (run_log_dir / "pull_snapshot.log").read_text(encoding="utf-8", errors="replace")[-1500:], "error": "snapshot pull failed"}, None

    pack_p = snap_dir / "p10_unified_frozen_pack.json"
    ledger_dir = snap_dir / "ledger_exports"
    cmd2 = [PULSE_PY, "-s", "-X", "utf8", str(SCRIPTS / "p10_1230_staging_pipeline.py"),
            "--stage-dir", str(stage_dir), "--pack-json", str(pack_p), "--ledger-dir", str(ledger_dir), "--formal-day"]
    rc2, dur2 = run_popen_monitored(cmd2, run_log_dir / "staging_pipeline.log", 9600, tid, tok)
    if rc2 != 0:
        return "FAILED", False, {"stage1_pull_rc": rc1, "stage2_pipeline_rc": rc2, "log_tail": (run_log_dir / "staging_pipeline.log").read_text(encoding="utf-8", errors="replace")[-1500:], "error": "staging pipeline failed"}, None

    qa_dir = stage_dir / "qa_archive"
    br = json.loads((qa_dir / "staging_build_result.json").read_text(encoding="utf-8"))
    after_sig = dir_signature(ROOT / "deliverables")
    deliverables_untouched = (before_sig == after_sig)
    freeze1 = _freeze_state_snapshot()
    freeze_no_unrecorded_publish = (freeze0.get("tencent_live_stat_rows") == freeze1.get("tencent_live_stat_rows")
                                    and freeze0.get("chain_last_live_stat_rows") == freeze1.get("chain_last_live_stat_rows"))

    # Strict staging acceptance (PM.validate_staging includes rehearsal watermark check + VER.run_full_acceptance)
    stage_deliv = stage_dir / "deliverables"
    pm_validate_ok, pm_validate_err = False, None
    try:
        PM.validate_staging(stage_deliv)
        pm_validate_ok = True
    except Exception as e:
        pm_validate_err = f"{type(e).__name__}: {str(e)[:400]}"

    pdf_qa = full_pdf_visual_and_layout_qa(stage_deliv, qa_dir)
    xl_qa = excel_readback_qa(stage_deliv, qa_dir)

    # Build post-6512 supplemental probability stratified human review sample on final frozen increment
    post6512_info = {}
    try:
        import build_supplemental_review_post6512 as BSR  # loaded from SCRIPTS below
    except ImportError:
        sys.path.insert(0, str(SCRIPTS))
        import build_supplemental_review_post6512 as BSR
    try:
        post6512_info = BSR.build_supplemental_review(work_root=ROOT)
    except Exception as e:
        post6512_info = {"built_ok": False, "error": f"{type(e).__name__}: {str(e)[:300]}"}

    all_qa_ok = bool(
        br.get("all_acceptance_gates_pass") is True and br.get("real_deliverables_untouched_verified") is True
        and br.get("original_input_tree_hash_invariant") is True and deliverables_untouched
        and pm_validate_ok and pdf_qa["pdf_full_qa_pass"] and xl_qa["excel_readback_pass"]
        and post6512_info.get("built_ok") is True
        and (freeze0.get("v11_master_online_match") is True and freeze1.get("v11_master_online_match") is True)
    )

    pointer = {
        "written_at_utc": utc_now(), "task_id": tid, "formal_delivery_state": "WAITING_APPROVAL" if all_qa_ok else "BUILD_QA_FAILED",
        "stage_dir": str(stage_dir), "stage_deliverables": str(stage_deliv), "snapshot_dir": str(snap_dir),
        "all_acceptance_gates_pass": all_qa_ok, "pm_validate_staging_ok": pm_validate_ok, "pm_validate_error": pm_validate_err,
        "pdf_full_qa": pdf_qa, "excel_readback_qa_summary": {"pass": xl_qa["excel_readback_pass"], "xlsx_root_count": xl_qa["xlsx_root_count"]},
        "post6512_review_package": post6512_info,
        "approved_staging_manifest_csv_sha256": sha256_file(stage_deliv / "交付文件清单与SHA256.csv"),
        "target_tree_sha256_at_build": PM.compute_target_tree_sha256(ROOT / "deliverables"),
        "freeze_binding": {"before_build": freeze0, "after_build": freeze1, "no_publish_during_freeze_build_verified": freeze_no_unrecorded_publish},
        "pack_collected_at_utc": json.loads(pack_p.read_text(encoding="utf-8")).get("pack", {}).get("collected_at_utc"),
        "promotion_attempted_in_build_step": False, "real_deliverables_69_unchanged": deliverables_untouched, "reused_verified_snapshot_from_earlier_freeze_today": bool(reuse_snap_arg), "snapshot_pack_sha256": sha256_file(pack_p),
    }
    atomic_json(LATEST_1230_POINTER, pointer)

    # Approval request DRAFT for responsible human (never self-approved)
    draft = {
        "status": "DRAFT_FOR_RESPONSIBLE_APPROVER_ONLY_NOT_APPROVAL",
        "instructions": "负责人审核 staging 文件与 QA 报告后，将本模板另存为 outputs/P10_1230_PROMOTION_APPROVAL.json，并人工填写 approved=true、approver、approved_at_utc；若正式 deliverables 在审批前变化，需重新确认 expected_target_tree_sha256。",
        "approved": False, "approver": "", "approved_at_utc": "",
        "approved_staging_manifest_sha256": pointer["approved_staging_manifest_csv_sha256"],
        "expected_target_tree_sha256": pointer["target_tree_sha256_at_build"],
        "staging_dir_for_review": str(stage_deliv),
    }
    atomic_json(STAGING_ROOT / "APPROVAL_REQUEST_DRAFT_FOR_REVIEWER.json", draft)

    summary = {
        "all_acceptance_gates_pass": all_qa_ok, "formal_delivery_state": "WAITING_APPROVAL" if all_qa_ok else "BUILD_QA_FAILED",
        "promotion_attempted": False, "promotion_performed": False,
        "stage_dir": str(stage_dir), "stage_deliverables": str(stage_deliv),
        "pdf_full_qa_pass": pdf_qa["pdf_full_qa_pass"], "excel_readback_pass": xl_qa["excel_readback_pass"],
        "pdf_pages_rendered_total": sum(p.get("pages_rendered", 0) for p in pdf_qa["per_pdf"]),
        "supplemental_post6512_review_ok": post6512_info.get("built_ok"),
        "freeze_no_publish_during_build": freeze_no_unrecorded_publish, "v11_master_version_online": freeze1.get("v11_master_version_online"), "v11_master_online_match": freeze1.get("v11_master_online_match"),
        "target_tree_sha256_at_build": pointer["target_tree_sha256_at_build"],
        "approved_staging_manifest_csv_sha256": pointer["approved_staging_manifest_csv_sha256"],
        "real_deliverables_untouched": deliverables_untouched, "pointer_path": str(LATEST_1230_POINTER),
        "output_path": str(LATEST_1230_POINTER), "checked_at_utc": utc_now(),
    }
    return ("SUCCEEDED" if all_qa_ok else "FAILED"), all_qa_ok, summary, LATEST_1230_POINTER


def h_1230_approval_promote_check(task):
    """Only handler allowed to invoke unified atomic promotion. Triggered by event signal or 14:00/18:00 slots."""
    if not LATEST_1230_POINTER.is_file():
        return "WAITING_APPROVAL", False, {"promotion_performed": False, "reason": "formal_staging_pointer_not_built_yet_waiting"}, LATEST_1230_POINTER
    pointer = json.loads(LATEST_1230_POINTER.read_text(encoding="utf-8"))
    res = promote_staging_via_unified_module(pointer)
    out_p = STAGING_ROOT / f"approval_check_result_{int(time.time())}.json"
    atomic_json(out_p, res)
    summary = dict(res)
    summary["output_path"] = str(out_p)
    summary["checked_at_utc"] = utc_now()
    st = res.get("status", "FAILED_PERMANENT")
    return st, (st == "SUCCEEDED"), summary, out_p


def h_1231_readonly_acceptance(task):
    tid, tok = task["task_id"], task.get("claim_token") or ""
    PM, VER = _load_pm_ver()
    tc_script = r'''
import json, subprocess, base64, urllib.request
def get_status(path):
    try:
        r = urllib.request.urlopen("http://127.0.0.1:8082" + path, timeout=25)
        return r.status, r.read()
    except Exception as e:
        return -1, str(e)[:200].encode()
def getj(path):
    s, b = get_status(path)
    try: return s, json.loads(b.decode("utf-8"))
    except Exception: return s, {"raw_brief": b.decode("utf-8","replace")[:200]}

b64 = base64.b64encode(b"SELECT count(*) FROM p10_incr.research_identity WHERE release_id LIKE 'p10-incr%'").decode()
pg_inc = int(subprocess.run(["python3","/home/ubuntu/rads/p10_deploy/pg_scalar_stdin.py", b64], capture_output=True, text=True, timeout=60).stdout.strip())

checks = {}
for name, path in [
    ("health", "/api/v1/health"), ("map_overview", "/api/v1/map/overview"), ("map_cities", "/api/v1/map/cities"),
    ("map_aggregate", "/api/v1/map/aggregate"), ("stat_national", "/api/v1/statistics/national"),
    ("stat_cities", "/api/v1/statistics/cities"), ("stat_city_110000", "/api/v1/statistics/city/110000"),
    ("attributes_sixdim_overview", "/api/v1/attributes/overview"), ("city_profile_overview", "/api/v1/city-profile/overview"),
    ("reports_index", "/api/v1/reports/index"), ("search_coverage", "/api/v1/search/coverage"), ("data_versions", "/api/v1/data/versions"),
    ("report_export_readonly_get", "/api/v1/reports/national-v9/export"),
]:
    s, b = get_status(path)
    checks[name] = {"http": s, "ok": s == 200, "bytes": len(b)}

# 2026 newly online record queryability: fulltext exact hit on a newest increment record
q_lex = "SELECT d.reporting_city_id, (SELECT string_agg(lex, ' ') FROM (SELECT lex FROM unnest(tsvector_to_array(d.tsv)) lex WHERE length(lex) BETWEEN 2 AND 4 AND lex ~ '^[一-鿿]{2,4}$' LIMIT 4) z) FROM p10_incr.search_document d JOIN p10_incr.research_identity r USING(message_id) WHERE r.release_id LIKE 'p10-incr%' ORDER BY d.message_id DESC LIMIT 1"
b64l = base64.b64encode(q_lex.encode()).decode()
ln_row = subprocess.run(["python3","/home/ubuntu/rads/p10_deploy/pg_scalar_stdin.py", b64l], capture_output=True, text=True, timeout=60).stdout.strip()
q2026_hit = {"kw": ln_row, "ok": False}
if "|" in ln_row:
    cid_t, kw_t = ln_row.split("|", 1)
    try:
        body = {"mode": "fulltext", "keyword": kw_t, "filters": {"reporting_city_id": cid_t}, "limit": 10}
        req = urllib.request.Request("http://127.0.0.1:8082/api/v1/search/query", data=json.dumps(body).encode(), headers={"Content-Type":"application/json"})
        with urllib.request.urlopen(req, timeout=30) as rr:
            fj = json.loads(rr.read().decode())
            res = (fj.get("data") or {}).get("results") or []
            q2026_hit = {"kw": kw_t, "city": cid_t, "http": rr.status, "returned_n": len(res), "ok": len(res) > 0}
    except Exception as e:
        q2026_hit = {"kw": kw_t, "ok": False, "error": str(e)[:120]}
checks["new_2026_fulltext_queryable"] = q2026_hit

s_n, j_n = getj("/api/v1/statistics/national")
live_stat = j_n.get("data", {}).get("overview", {}).get("current_identity_rows")
def ins(name, fmt):
    return subprocess.run(["sudo","-n","docker","inspect","--format",fmt,name], capture_output=True, text=True).stdout.strip()
tree_out = subprocess.run(["sudo","-n","docker","exec","ra-app-web","sh","-c","find /usr/share/nginx/html -type f | sort | xargs sha256sum | sha256sum && find /usr/share/nginx/html -type f | wc -l"], capture_output=True, text=True, check=True).stdout.strip().splitlines()
print("TC1231 " + json.dumps({"api_checks": checks, "pg_increment": pg_inc, "live_stat_rows": live_stat,
    "containers": {n: ins(n, "{{.Id}}") for n in ("ra-app-web","ra-app-backend","ra-app-data")},
    "web_image": ins("ra-app-web", "{{.Image}}"), "web_static_tree_sha256": tree_out[0].split()[0], "web_static_file_count": int(tree_out[1])}, ensure_ascii=False))
'''
    p = ssh_tc("python3 -", input_bytes=tc_script.encode("utf-8"), timeout=180)
    lease_refresh(tid, tok)
    if p.returncode != 0 or "TC1231" not in p.stdout.decode("utf-8", "replace"):
        return "FAILED", False, {"error": p.stderr.decode("utf-8", "replace")[-400:]}, None
    tc_d = json.loads(p.stdout.decode("utf-8", "replace").split("TC1231", 1)[1].strip().splitlines()[0])

    ad_code = "import subprocess, json; r=subprocess.run(['/root/miniconda3/bin/supervisorctl','-c','/root/autodl-tmp/p93_persistent/supervisor/supervisord.conf','status'],capture_output=True,text=True); lines=[l for l in r.stdout.splitlines() if l.strip()]; w=subprocess.run(\"ps -eo args | grep official_global_collector_lab.py | grep -v grep | wc -l\",shell=True,capture_output=True,text=True); print(json.dumps({'sup_total':len(lines),'sup_running':sum(1 for l in lines if 'RUNNING' in l),'worker_procs':int(w.stdout.strip())}))"
    pa = ssh_auto(f"{PY_REMOTE} -s -", input_bytes=ad_code.encode("utf-8"), timeout=60)
    ad_d = json.loads(pa.stdout.decode().strip().splitlines()[-1]) if pa.returncode == 0 else {}

    import openpyxl
    review_files = sorted((ROOT / "outputs" / "人工抽样复核").glob("已上线6512条_人工抽样复核表*.xlsx"))
    review_info = {"files_found": len(review_files), "human_review_status": "HUMAN_REVIEW_PENDING"}
    if review_files:
        rf = review_files[0]
        wb = openpyxl.load_workbook(str(rf), read_only=True, data_only=True)
        ws = wb[wb.sheetnames[0]]
        it = ws.iter_rows(values_only=True)
        hdr = list(next(it))
        hcols = [i for i, h in enumerate(hdr) if h and any(k in str(h) for k in ("人工复核结论", "人工判定", "人工复核结果", "human_decision", "review_decision"))]
        filled, n_rows = 0, 0
        for row in it:
            if any(c is not None and str(c).strip() != "" for c in row):
                n_rows += 1
            for ci in hcols:
                if ci < len(row) and row[ci] is not None and str(row[ci]).strip() not in ("", "HUMAN_REVIEW_PENDING"):
                    filled += 1
        wb.close()
        review_info = {"file": rf.name, "rows": n_rows, "nonempty_human_decisions": filled,
                       "human_review_status": ("PARTIAL_REAL_HUMAN_INPUT_RECORDED" if filled > 0 else "HUMAN_REVIEW_PENDING")}

    # Deliverables integrity via read-only manifest verification (works for both original 69 and promoted set)
    man_res = VER.verify_manifest_sha(ROOT / "deliverables")
    promo_pointer = json.loads(LATEST_1230_POINTER.read_text(encoding="utf-8")) if LATEST_1230_POINTER.exists() else {}
    formal_state = ("PROMOTED_APPROVED_SET_IN_PLACE" if (promo_pointer.get("formal_delivery_state") == "PROMOTED_VERIFIED" or (promo_pointer.get("target_tree_sha256_at_build") and PM.compute_target_tree_sha256(ROOT / "deliverables") != promo_pointer.get("target_tree_sha256_at_build") and man_res.get("manifest_gate_pass"))) else "ORIGINAL_OR_UNPROMOTED_MANIFEST_VERIFIED")

    api_all_ok = all(v["ok"] for k, v in tc_d["api_checks"].items() if k != "new_2026_fulltext_queryable")
    stat_ok = int(tc_d["live_stat_rows"]) == 4558403 + int(tc_d["pg_increment"])
    web_ok = (tc_d["containers"]["ra-app-web"] == EXPECTED_WEB_ID and tc_d["web_static_tree_sha256"] == EXPECTED_WEB_STATIC_TREE_SHA256 and int(tc_d["web_static_file_count"]) == EXPECTED_WEB_STATIC_FILE_COUNT)
    ad_ok = ad_d.get("worker_procs") == 16 and ad_d.get("sup_running") == ad_d.get("sup_total") and (ad_d.get("sup_running") or 0) >= 25
    acc_ok = bool(api_all_ok and stat_ok and web_ok and ad_ok and man_res["manifest_gate_pass"])
    ev_p = OUT_LEDGER / f"P10_1231_ReadOnly_Acceptance_{int(time.time())}.json"
    summary = {
        "acceptance_ok": acc_ok, "api_all_200_incl_report_export": api_all_ok, "stat_rows_closure_ok": stat_ok,
        "new_2026_fulltext_queryable_ok": tc_d["api_checks"]["new_2026_fulltext_queryable"]["ok"],
        "web_frontend_and_79_static_files_untouched": web_ok, "deliverables_manifest_sha256_gate_pass": man_res["manifest_gate_pass"],
        "deliverables_manifest_rows": man_res.get("manifest_rows"), "formal_promotion_status": formal_state,
        "containers": {k: v[:12] for k, v in tc_d["containers"].items()}, "autodl": ad_d,
        "human_550_review": review_info, "lab_server_used": False, "paid_deepseek_calls": 0,
        "output_path": str(ev_p), "checked_at_utc": utc_now(),
    }
    atomic_json(ev_p, summary)
    return ("SUCCEEDED" if acc_ok else "FAILED"), acc_ok, summary, ev_p


LOCAL_HANDLERS = {
    "TENCENT_PUBLISH_CLOSURE_VERIFY": h_tencent_publish_closure_verify,
    "MILESTONE_72H_LOCAL_PULL_AND_SHA256": h_72h_local_pull_and_sha256,
    "MILESTONE_1230_FORMAL_REPORT_BUILD": h_1230_formal_report_build,
    "MILESTONE_1230_APPROVAL_PROMOTE_CHECK": h_1230_approval_promote_check,
    "MILESTONE_1231_READONLY_ACCEPTANCE": h_1231_readonly_acceptance,
}


def execute_one_claimed(task):
    tid, tt = task["task_id"], task["task_type"]
    t0 = time.time()
    if tt not in LOCAL_WHITELIST_TYPES or tt not in LOCAL_HANDLERS:
        summary = {"error": f"task_type {tt} not in local bridge whitelist"}
        write_bridge_result(task, "FAILED_PERMANENT", False, summary, None, summary["error"])
        return summary
    write_status_brief("RUNNING_LOCAL_TASK", current_task={"task_id": tid, "task_type": tt, "claim_token_prefix": (task.get("claim_token") or "")[:8], "started_at_utc": utc_now()})
    try:
        st, ok, summary, outp = LOCAL_HANDLERS[tt](task)
    except StaleLeaseError as e:
        st, ok, summary, outp = "FAILED", False, {"error": f"stale_lease_aborted_locally:{e}"}, None
    except Exception as e:
        st, ok, summary, outp = "FAILED", False, {"error": f"{type(e).__name__}: {str(e)[:400]}", "traceback_tail": traceback.format_exc()[-1500:]}, None
    res = write_bridge_result(task, st, ok, summary, outp, summary.get("error"))
    write_status_brief("IDLE_AFTER_TASK", last_completed={"task_id": tid, "task_type": tt, "orchestrator_state": res.get("state"), "receipt_accepted": res.get("accepted"), "elapsed_s": round(time.time() - t0, 1)})
    return {"task_id": tid, "sent_status": st, "acceptance_ok": ok, "orchestrator_response": res}


def write_status_brief(state_label, current_task=None, last_completed=None, sleep_resumes=None):
    prev = {}
    if STATUS_P.exists():
        try:
            prev = json.loads(STATUS_P.read_text(encoding="utf-8"))
        except Exception:
            prev = {}
    obj = {
        "pid": os.getpid(), "heartbeat_utc": utc_now(), "state": state_label,
        "current_task": current_task, "last_completed": last_completed if last_completed is not None else prev.get("last_completed"),
        "total_completed_tasks": int(prev.get("total_completed_tasks") or 0) + (1 if last_completed is not None else 0),
        "sleep_or_stall_resume_events": (int(prev.get("sleep_or_stall_resume_events") or 0) + int(sleep_resumes or 0)),
        "autonomous_scope_note": "本机执行桥依赖 Windows 开机且已登录会话运行；Windows 关机/休眠/注销时本地任务由总控保留在持久队列并在本机恢复后按租约与 claim_token 安全续跑，不虚报服务器端可独立完成 Windows 本地文件构建",
    }
    atomic_json(STATUS_P, obj)


def signal_approval_if_token_present():
    if not APPROVAL_TOKEN_PATH.is_file():
        return
    try:
        raw = APPROVAL_TOKEN_PATH.read_bytes()
        r = bridge_remote_cli("--bridge-signal-approval", input_bytes=raw, timeout=60)
        return r
    except Exception as e:
        with open(ERR_LOG, "a", encoding="utf-8") as f:
            f.write(f"\n{utc_now()} approval signal transient error: {e}\n")


def main():
    # Direct handler test entry (bypasses loop mutex so tests don't require stopping daemon; never for real promotion)
    if "--direct-handler-test" in sys.argv:
        req = json.loads(sys.stdin.read())
        tt = req["task_type"]
        assert tt in LOCAL_HANDLERS
        assert tt != "MILESTONE_1230_FORMAL_REPORT_BUILD", "formal build runs only via scheduled orchestrator task"
        st, ok, summary, outp = LOCAL_HANDLERS[tt]({"task_id": "directtest_" + str(int(time.time())), "claim_token": "", "task_type": tt, "payload": req.get("payload") or {}})
        out_p = OUT_LEDGER / f"DirectHandlerTest_{tt}_{int(time.time())}.json"
        atomic_json(out_p, {"status": st, "acceptance_ok": ok, "summary": summary})
        print(json.dumps({"status": st, "acceptance_ok": ok, "summary": summary}, ensure_ascii=False, default=str))
        return 0

    m = ctypes.windll.kernel32.CreateMutexW(None, False, "Local\\RADS_P10_OrchLocalBridge_Mutex_v2")
    if ctypes.windll.kernel32.GetLastError() == 183:
        print("LOCAL_BRIDGE_ANOTHER_INSTANCE_MUTEX_HELD")
        return 0

    write_status_brief("IDLE_LOOP_START")
    last_wall = time.time()
    while True:
        try:
            now_w = time.time()
            slept = 1 if (now_w - last_wall) > 120 else 0
            last_wall = now_w
            r = bridge_remote_cli("--bridge-claim", "--local-pid", str(os.getpid()), timeout=60)
            task = r.get("claimed")
            if task is None:
                # Event-driven approval check on every idle poll (also after sleep/resume)
                signal_approval_if_token_present()
                write_status_brief("IDLE_POLLING_NO_DUE_LOCAL_TASK", sleep_resumes=slept)
                time.sleep(30)
                continue
            execute_one_claimed(task)
            # Immediately check approval token after build task completes so approval can proceed without delay
            signal_approval_if_token_present()
            time.sleep(2)
        except Exception:
            with open(ERR_LOG, "a", encoding="utf-8") as f:
                f.write(f"\n=== {utc_now()} ===\n{traceback.format_exc()}\n")
            write_status_brief("TRANSIENT_BRIDGE_ERROR_RETRYING")
            time.sleep(30)


if __name__ == "__main__":
    main()
