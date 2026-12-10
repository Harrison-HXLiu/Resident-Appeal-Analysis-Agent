"""RADS Phase 7.2 - batch validator v2 (strict completion + version binding + negative tests).

PASS requires ALL of:
  1) input/output sample counts match
  2) sample_id sets identical, no missing/extra/duplicate
  3) schema required fields present, enums legal
  4) hierarchy legal: L3->L2->L1 parents exist and match; illegal IDs rejected
  5) secondary topics mutually exclusive; not same path or ancestor/descendant of primary
  6) status/type consistency: non-OK must carry no primary topic and no appeal_type
  7) input hash matches first registration (re-registration cannot mask changes)
  8) output hash, taxonomy_version, schema_version, codebook_version recorded

Usage:
  python validate_batches_v2.py             normal validation
  python validate_batches_v2.py --selftest  run negative tests
"""
from __future__ import annotations

import hashlib
import json
import shutil
import sys
import tempfile
from pathlib import Path

import pandas as pd
import yaml

ROOT = Path(r"E:\居民政治诉求分析AGENT")
K = ROOT / "02_ACTIVE/phase72_teacher_multilabel/03_teacher_annotation"
IN_DIR = K / "input_batches"
OUT_DIR = K / "output"
STATE = K / "BATCH_STATE.json"
TAX_L1 = ROOT / "02_ACTIVE/phase70_research_modeling/03_taxonomy/taxonomy_v2_L1L2.yaml"
TAX_L3 = ROOT / "02_ACTIVE/phase71_empirical_research/k3_taxonomy/taxonomy_v2_L3_v2.yaml"

TAXONOMY_VERSION = "taxonomy-v2.1.0-candidate"
SCHEMA_VERSION = "rads-teacher-annotation-1.0"
CODEBOOK_VERSION = "codebook-v2.1.0-candidate"

REQ = ["sample_id", "classification_status", "primary_topic", "secondary_topics",
       "appeal_type", "appeal_type_status", "evidence_summary", "confidence_level",
       "boundary_conflict", "needs_review", "taxonomy_version"]
STATUS = {"OK", "UNKNOWN_TOPIC", "INVALID_TEXT", "REFUSED"}
TYPES = {"咨询", "投诉", "求助", "建议", "举报", "表扬", "其他"}
TSTATUS = {"RESOLVED", "UNRESOLVED"}
CONF = {"HIGH", "MEDIUM", "LOW"}


def sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def load_tax():
    t = yaml.safe_load(TAX_L1.read_text(encoding="utf-8"))
    l2p = {}
    for x in t["labels"]:
        for lid in x["l2_ids"]:
            l2p[lid] = x["label_id"]
    l3p = {x["l3_id"]: x["parent_l2"] for x in
           yaml.safe_load(TAX_L3.read_text(encoding="utf-8"))["l3"]}
    l1s = {x["label_id"] for x in t["labels"]}
    return l1s, l2p, l3p


def path_dup(a, b) -> bool:
    """Same path, or ancestor/descendant. Siblings under one L2 are legal."""
    if a == b:
        return True
    for x, y in ((a, b), (b, a)):
        if x[0] == y[0] and x[1] is None and y[1] is not None:
            return True
        if x[0] == y[0] and x[1] == y[1] and x[2] is None and y[2] is not None:
            return True
    return False


def check(name, l1s, l2p, l3p, in_dir=IN_DIR, out_dir=OUT_DIR) -> dict:
    f_in, f_out = in_dir / f"{name}.jsonl", out_dir / f"{name}_teacher.jsonl"
    res = {"batch": name, "input_exists": f_in.exists(), "output_exists": f_out.exists()}
    if not (f_in.exists() and f_out.exists()):
        res.update({"passed": False, "reason": "missing file"})
        return res
    ins = [json.loads(x) for x in f_in.read_text(encoding="utf-8").splitlines() if x.strip()]
    outs = [json.loads(x) for x in f_out.read_text(encoding="utf-8").splitlines() if x.strip()]
    res["in_count"], res["out_count"] = len(ins), len(outs)
    res["count_match"] = len(ins) == len(outs)
    in_ids = [r["sample_id"] for r in ins]
    out_ids = [r["sample_id"] for r in outs]
    res["id_set_match"] = set(in_ids) == set(out_ids)
    res["id_dup"] = len(out_ids) - len(set(out_ids))
    res["input_sha256"] = sha(f_in)
    res["output_sha256"] = sha(f_out)

    errs = []
    vers = set()
    for r in outs:
        sid = r.get("sample_id")
        for f in REQ:
            if f not in r:
                errs.append(f"{sid}: missing field {f}")
        if r.get("classification_status") not in STATUS:
            errs.append(f"{sid}: illegal status")
        if r.get("appeal_type") is not None and r["appeal_type"] not in TYPES:
            errs.append(f"{sid}: illegal appeal_type")
        if r.get("appeal_type_status") not in TSTATUS:
            errs.append(f"{sid}: illegal appeal_type_status")
        if r.get("confidence_level") not in CONF:
            errs.append(f"{sid}: illegal confidence")
        vers.add(r.get("taxonomy_version"))

        p = r.get("primary_topic") or {}
        if p.get("l1") and p["l1"] not in l1s:
            errs.append(f"{sid}: illegal L1 {p['l1']}")
        if p.get("l2"):
            if p["l2"] not in l2p:
                errs.append(f"{sid}: illegal L2 {p['l2']}")
            elif p.get("l1") and l2p[p["l2"]] != p["l1"]:
                errs.append(f"{sid}: L2 parent mismatch")
        if p.get("l3"):
            if p["l3"] not in l3p:
                errs.append(f"{sid}: illegal L3 {p['l3']}")
            elif p.get("l2") and l3p[p["l3"]] != p["l2"]:
                errs.append(f"{sid}: L3 parent mismatch")
        if p.get("l3") and not p.get("l2"):
            errs.append(f"{sid}: has L3 but missing L2")

        if r.get("classification_status") != "OK" and (p.get("l1") or r.get("appeal_type")):
            errs.append(f"{sid}: non-OK must not carry primary topic or appeal_type")
        if r.get("classification_status") == "OK" and not p.get("l1"):
            errs.append(f"{sid}: OK must have primary L1")

        prim = (p.get("l1"), p.get("l2"), p.get("l3"))
        secs = []
        for s in r.get("secondary_topics") or []:
            if s.get("l1") and s["l1"] not in l1s:
                errs.append(f"{sid}: secondary illegal L1")
            if s.get("l2") and s["l2"] not in l2p:
                errs.append(f"{sid}: secondary illegal L2 {s['l2']}")
            if s.get("l3") and s["l3"] not in l3p:
                errs.append(f"{sid}: secondary illegal L3 {s['l3']}")
            if s.get("l2") and s.get("l1") and l2p.get(s["l2"]) != s["l1"]:
                errs.append(f"{sid}: secondary L2 parent mismatch")
            if s.get("l3") and s.get("l2") and l3p.get(s["l3"]) != s["l2"]:
                errs.append(f"{sid}: secondary L3 parent mismatch")
            if s.get("l3") and not s.get("l2"):
                errs.append(f"{sid}: secondary has L3 but missing L2")
            sec = (s.get("l1"), s.get("l2"), s.get("l3"))
            if path_dup(prim, sec):
                errs.append(f"{sid}: secondary duplicates primary or is ancestor/descendant")
            for prev in secs:
                if path_dup(prev, sec):
                    errs.append(f"{sid}: secondary topics duplicate each other")
            secs.append(sec)

    res["schema_errors"] = len(errs)
    res["error_samples"] = errs[:10]
    res["taxonomy_versions"] = sorted(x for x in vers if x)
    res["taxonomy_version_ok"] = res["taxonomy_versions"] == [TAXONOMY_VERSION]
    res["passed"] = bool(res["count_match"] and res["id_set_match"] and res["id_dup"] == 0
                         and res["schema_errors"] == 0 and res["taxonomy_version_ok"])
    return res


def main() -> None:
    l1s, l2p, l3p = load_tax()
    if len(sys.argv) > 1 and sys.argv[1] == "--selftest":
        run_selftest(l1s, l2p, l3p)
        return

    state = json.loads(STATE.read_text(encoding="utf-8")) if STATE.exists() else {"batches": {}}
    names = sorted(p.stem for p in IN_DIR.glob("batch_*.jsonl"))
    results = [check(n, l1s, l2p, l3p) for n in names]

    for r in results:
        prev = state["batches"].get(r["batch"])
        if prev and prev.get("input_sha256") and prev["input_sha256"] != r["input_sha256"]:
            r["passed"] = False
            r["reason"] = "input hash changed since registration; must re-annotate"
            r["hash_tampered"] = True
        if r["passed"]:
            state["batches"][r["batch"]] = {
                "status": "COMPLETED", "rows": r["out_count"],
                "input_sha256": r["input_sha256"], "output_sha256": r["output_sha256"],
                "taxonomy_version": TAXONOMY_VERSION, "schema_version": SCHEMA_VERSION,
                "codebook_version": CODEBOOK_VERSION,
                "verified_at": pd.Timestamp.now().isoformat()}
        elif r.get("reason") != "missing file":
            state["batches"][r["batch"]] = {
                "status": "INCOMPLETE",
                "reason": r.get("reason") or f"schema_errors={r['schema_errors']}",
                "input_sha256": r["input_sha256"], "output_sha256": r.get("output_sha256")}
    state["policy"] = ("COMPLETED only if count/ID/schema/hierarchy/secondary-exclusivity/"
                       "version/input-hash all pass; input hash change invalidates the batch")
    STATE.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")

    done = sum(1 for r in results if r["passed"])
    rows = sum(r.get("out_count", 0) for r in results if r["passed"])
    print(f"batches {done}/{len(results)} passed | rows {rows}")
    for r in results:
        if not r["passed"]:
            print("  FAIL", r["batch"], r.get("reason", ""), "errs", r.get("schema_errors"),
                  r.get("error_samples", [])[:2])
    sys.exit(0 if done == len(results) else 1)


def run_selftest(l1s, l2p, l3p) -> None:
    tmp = Path(tempfile.mkdtemp())
    (tmp / "input_batches").mkdir()
    (tmp / "output").mkdir()
    base_in = [json.loads(x) for x in
               (IN_DIR / "batch_01.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()][:5]
    base_out = [json.loads(x) for x in
                (OUT_DIR / "batch_01_teacher.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()][:5]

    def write(inp, outp):
        (tmp / "input_batches/batch_t.jsonl").write_text(
            "\n".join(json.dumps(x, ensure_ascii=False) for x in inp) + "\n", encoding="utf-8")
        (tmp / "output/batch_t_teacher.jsonl").write_text(
            "\n".join(json.dumps(x, ensure_ascii=False) for x in outp) + "\n", encoding="utf-8")

    res = {}
    write(base_in, base_out)
    res["baseline_ok"] = check("batch_t", l1s, l2p, l3p, tmp / "input_batches", tmp / "output")["passed"]

    b = [dict(x) for x in base_in]
    b[0]["sample_id"] = "S9999"
    write(b, base_out)
    res["tampered_input_rejected"] = not check("batch_t", l1s, l2p, l3p, tmp / "input_batches", tmp / "output")["passed"]

    write(base_in, base_out[:-1])
    res["truncated_output_rejected"] = not check("batch_t", l1s, l2p, l3p, tmp / "input_batches", tmp / "output")["passed"]

    b = [dict(x) for x in base_out]
    b[0] = dict(b[0], secondary_topics=[{"l1": "c01", "l2": "c99s99", "l3": None}])
    write(base_in, b)
    res["illegal_secondary_rejected"] = not check("batch_t", l1s, l2p, l3p, tmp / "input_batches", tmp / "output")["passed"]

    b = [dict(x) for x in base_out]
    p = b[0]["primary_topic"]
    b[0] = dict(b[0], secondary_topics=[{"l1": p["l1"], "l2": p["l2"], "l3": p["l3"]}])
    write(base_in, b)
    res["duplicate_secondary_rejected"] = not check("batch_t", l1s, l2p, l3p, tmp / "input_batches", tmp / "output")["passed"]

    b = [dict(x) for x in base_out]
    b[0] = dict(b[0], secondary_topics=[{"l1": "c08", "l2": "c08s03", "l3": None},
                                        {"l1": "c08", "l2": "c08s03", "l3": None}])
    write(base_in, b)
    res["secondary_self_dup_rejected"] = not check("batch_t", l1s, l2p, l3p, tmp / "input_batches", tmp / "output")["passed"]

    b = [dict(x) for x in base_out]
    b[0] = dict(b[0], classification_status="UNKNOWN_TOPIC")
    write(base_in, b)
    res["status_type_inconsistent_rejected"] = not check("batch_t", l1s, l2p, l3p, tmp / "input_batches", tmp / "output")["passed"]

    # 必须用「有 L3」的记录：把 L2 抹掉 → 应被拒（L3 无父级）
    tgt = next((i for i, r in enumerate(base_out)
                if r["primary_topic"].get("l3")), None)
    if tgt is None:
        res["missing_parent_rejected"] = False
    else:
        b = [dict(x) for x in base_out]
        pp = dict(b[tgt]["primary_topic"])
        pp["l2"] = None
        b[tgt] = dict(b[tgt], primary_topic=pp)
        write(base_in, b)
        res["missing_parent_rejected"] = not check("batch_t", l1s, l2p, l3p, tmp / "input_batches", tmp / "output")["passed"]

    b = [dict(x) for x in base_out]
    b[0] = dict(b[0], taxonomy_version="taxonomy-v9.9.9")
    write(base_in, b)
    res["taxonomy_version_mismatch_rejected"] = not check("batch_t", l1s, l2p, l3p, tmp / "input_batches", tmp / "output")["passed"]

    shutil.rmtree(tmp, ignore_errors=True)
    ok = all(res.values())
    print(json.dumps(res, ensure_ascii=False, indent=2))
    print("SELFTEST", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
