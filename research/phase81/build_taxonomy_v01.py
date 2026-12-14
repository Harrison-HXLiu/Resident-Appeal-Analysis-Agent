#!/usr/bin/env python3
"""Build Phase 8.1 frozen taxonomy (18 L1 / 158 L2), Codebook and crosswalks from client V0.1 Excel."""
from __future__ import annotations

import argparse
import collections
import csv
import hashlib
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import openpyxl

ACTIVE81 = Path(__file__).resolve().parents[3]
PROJECT_ROOT = ACTIVE81.parents[1]
ACTIVE = PROJECT_ROOT / "02_ACTIVE"
L1_CONFIRMED_RENAME = {"L01": ("住房及服务", "住房")}
V4_TO_V3_SPLIT = {"c17s07"}  # v3 label split into two v4 labels


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def write_csv(path: Path, rows: list[dict], fieldnames: list[str] | None = None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if fieldnames is None:
        fieldnames = list(rows[0].keys()) if rows else []
    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def parse_excel(xlsx: Path):
    wb = openpyxl.load_workbook(xlsx, data_only=True)
    ws = wb.worksheets[0]
    l2 = []
    for row in ws.iter_rows(min_row=6, max_row=ws.max_row, values_only=True):
        if not row[1]:
            continue
        l2.append({
            "l2_id": str(row[1]).strip(),
            "l1_id": str(row[2]).strip(),
            "l1_name_raw": str(row[3]).strip(),
            "l2_name": str(row[4]).strip(),
            "definition": str(row[5] or "").strip(),
            "exclusion": str(row[6] or "").strip(),
            "rule_ids": str(row[7] or "").strip(),
            "handling": str(row[8] or "").strip(),
            "empirical_status": str(row[9] or "").strip(),
        })
    ws2 = wb.worksheets[1]
    boundary = []
    for row in ws2.iter_rows(min_row=6, max_row=ws2.max_row, values_only=True):
        if not row[1]:
            continue
        # Data rows are shifted one column left vs the header: B rule, C topic pair, D overlap count,
        # E scenario, F expected L1, G expected L2, H decision/basis. Preserve raw grid for audit.
        boundary.append({
            "rule_id": str(row[1]).strip(),
            "topic_pair": str(row[2] or "").strip(),
            "overlap_count_raw": str(row[3] or "").strip(),
            "scenario": str(row[4] or "").strip(),
            "expected_l1": str(row[5] or "").strip(),
            "expected_l2": str(row[6] or "").strip(),
            "decision_basis": str(row[7] or "").strip(),
        })
    return l2, boundary


def build_taxonomy(l2: list[dict], boundary: list[dict], xlsx_sha: str):
    handling_counter = collections.Counter(r["handling"] for r in l2)
    status_counter = collections.Counter(r["empirical_status"] for r in l2)
    l2_ids = sorted(r["l2_id"] for r in l2)
    if len(l2) != 158 or len(set(l2_ids)) != 158:
        raise SystemExit(f"expected 158 unique L2, got rows={len(l2)} unique={len(set(l2_ids))}")
    if l2_ids != sorted(set(l2_ids)):
        raise SystemExit("duplicate L2 ids")
    l1_ids = []
    for r in l2:
        if r["l1_id"] not in l1_ids:
            l1_ids.append(r["l1_id"])
    if len(l1_ids) != 18:
        raise SystemExit(f"expected 18 L1, got {len(l1_ids)}")
    out_l1 = []
    for lid in l1_ids:
        rows = [r for r in l2 if r["l1_id"] == lid]
        raw_names = sorted({r["l1_name_raw"] for r in rows})
        if len(raw_names) != 1:
            raise SystemExit(f"inconsistent L1 name for {lid}: {raw_names}")
        raw = raw_names[0]
        confirmed, raw_note = L1_CONFIRMED_RENAME.get(lid, (raw, None))
        out_l1.append({
            "l1_id": lid,
            "l1_name": confirmed,
            "source_l1_name": raw,
            "client_confirmed_rename": raw_note is not None,
            "l2_count": len(rows),
            "l2_ids": [r["l2_id"] for r in rows],
        })
    l1_name_by_id = {x["l1_id"]: x["l1_name"] for x in out_l1}
    out_l2 = []
    for r in l2:
        out_l2.append({
            "l2_id": r["l2_id"],
            "l1_id": r["l1_id"],
            "l1_name": l1_name_by_id[r["l1_id"]],
            "l2_name": r["l2_name"],
            "definition": r["definition"],
            "exclusion_or_transfer": r["exclusion"],
            "boundary_rule_ids": r["rule_ids"],
            "handling": r["handling"],
            "empirical_status": r["empirical_status"],
            "hierarchy": f"{r['l1_id']}/{r['l2_id']}",
        })
    taxonomy = {
        "schema_version": "8.1.0",
        "taxonomy_version": "rads-taxonomy-v0.1-l1-confirmed",
        "taxonomy_status": "CLIENT_CONFIRMED_L1_18__V0.1_158_L2_EMPIRICAL_BASELINE",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source_file": "居民政策诉求主题标签体系 V0.1.xlsx",
        "source_sha256": xlsx_sha,
        "counts": {"l1": len(out_l1), "l2": len(out_l2), "boundary_rules": len(boundary)},
        "l1_confirmed_rename": {"L01": {"from": "住房", "to": "住房及服务", "stable_id_preserved": True}},
        "l1_handling_counts": dict(handling_counter),
        "l1_empirical_status_counts": dict(status_counter),
        "principles": [
            "一级标签18个领域由甲方确认，本轮不再开展一级合并、拆分和新增；L01稳定ID保留，名称统一为“住房及服务”。",
            "二级标签以甲方《居民政策诉求主题标签体系 V0.1.xlsx》的158类及分类边界为固定实证研究基线，不将旧分类结果简单改名冒充新版结果。",
            "单条留言保留唯一主要一级、主要二级及多个独立次要议题；次要议题可跨一级；仅能确定一级时允许二级为空。",
            "分类以居民希望解决的具体事项为准；多主题留言按核心诉求定主标签，独立次要诉求另行记录。",
            "二级标签实证状态区分沿用与改动类别；改动类别需在五项实证研究中定向验证，最终调整由甲方决定。",
            "稳定性：T001–T160为固定内部ID；原始Excel未使用T022、T028，保持空缺不复用。",
        ],
        "l1": out_l1,
        "l2": out_l2,
        "boundary_rules": boundary,
    }
    return taxonomy


def build_crosswalk_v4_to_v01(taxonomy: dict):
    v4_path = ACTIVE / "phase73_topic_attribute_research/02_taxonomy/TAXONOMY_V4_CANDIDATE.json"
    v4 = json.load(open(v4_path, encoding="utf-8"))
    v3_path = ACTIVE / "phase72_teacher_multilabel/02_taxonomy/v3/TAXONOMY_V3_CANDIDATE.json"
    v3 = json.load(open(v3_path, encoding="utf-8"))
    v01_by_id = {r["l2_id"]: r for r in taxonomy["l2"]}
    l1_map = {f"c{i:02d}": f"L{i:02d}" for i in range(1, 19)}
    v4_by_l1 = collections.defaultdict(list)
    v01_by_l1 = collections.defaultdict(list)
    for x in v4["l2"]:
        v4_by_l1[x["parent_l1"]].append(x)
    for x in taxonomy["l2"]:
        v01_by_l1[x["l1_id"]].append(x)
    explicit = {
        "c03s01": "T020", "c03s02": "T021", "c03s03": "T021", "c03s04": "T023",
        "c03s05": "T024", "c03s06": "T025", "c03s07": "T026", "c03s08": "T027", "c03s09": "T027",
    }
    mapping = {}
    for cid, lid in l1_map.items():
        olds = v4_by_l1[cid]
        news = v01_by_l1[lid]
        if cid == "c03":
            for o in olds:
                mapping[o["id"]] = explicit[o["id"]]
        else:
            if len(olds) != len(news):
                raise SystemExit(f"unexpected count mismatch {cid}: v4={len(olds)} v01={len(news)}")
            for o, n in zip(olds, news):
                mapping[o["id"]] = n["l2_id"]
    if set(mapping) != {x["id"] for x in v4["l2"]}:
        raise SystemExit("crosswalk did not cover all v4 L2")
    if set(mapping.values()) != set(v01_by_id):
        raise SystemExit("crosswalk did not cover all v01 L2")
    rev = collections.defaultdict(list)
    for k, v in mapping.items():
        rev[v].append(k)
    v4_scope_adjusted = set(v4.get("l2_changes", {}).get("scope_adjusted", []))
    v4_by_id = {x["id"]: x for x in v4["l2"]}
    v4_l1_name = {x["id"]: x["name"] for x in v4["l1"]}
    rows = []
    for old_id in sorted(v4_by_id):
        tid = mapping[old_id]
        n = v01_by_id[tid]
        o = v4_by_id[old_id]
        relation = "MERGED_INTO" if len(rev[tid]) > 1 else "ONE_TO_ONE"
        eligible = (n["handling"] == "沿用原口径" and relation == "ONE_TO_ONE"
                    and old_id not in v4_scope_adjusted and old_id not in V4_TO_V3_SPLIT)
        if eligible:
            inherit = "INHERIT_ELIGIBLE"
        elif relation == "MERGED_INTO":
            inherit = "REVIEW_REQUIRED_V01_MERGED"
        elif old_id in V4_TO_V3_SPLIT:
            inherit = "REVIEW_REQUIRED_V4_SPLIT"
        elif old_id in v4_scope_adjusted:
            inherit = "REVIEW_REQUIRED_V4_SCOPE_ADJUSTED"
        else:
            inherit = "REVIEW_REQUIRED_V01_CHANGE"
        rows.append({
            "v4_l2_id": old_id, "v4_l1_id": o["parent_l1"], "v4_l1_name": v4_l1_name.get(o["parent_l1"], ""),
            "v4_l2_name": o["name"], "v4_change": o.get("change", ""),
            "v4_scope_adjusted": old_id in v4_scope_adjusted,
            "v01_l2_id": tid, "v01_l1_id": n["l1_id"], "v01_l1_name": n["l1_name"], "v01_l2_name": n["l2_name"],
            "v01_handling": n["handling"], "v01_empirical_status": n["empirical_status"],
            "v4_to_v01_relation": relation, "v01_source_count": len(rev[tid]),
            "v01_source_ids": "|".join(rev[tid]), "inherit_policy_v4_to_v01": inherit,
        })
    return rows, v4, v3


def build_crosswalk_v21_to_v01(v3_rows, xwalk4_rows):
    base = ACTIVE / "phase72_teacher_multilabel/02_taxonomy/v3"
    v23 = list(csv.DictReader(open(base / "CROSSWALK_V2_TO_V3.csv", encoding="utf-8-sig")))
    v4_rows_by_id = {r["v4_l2_id"]: r for r in xwalk4_rows}
    rows = []
    for r in v23:
        v2id = (r.get("v2_l2_id") or "").strip()
        v2name = (r.get("v2_l2_name") or "").strip()
        v3id = (r.get("v3_l2_id") or "").strip()
        change = (r.get("change") or "").strip()
        sem = (r.get("semantic_equivalence") or "").strip()
        candidates = []
        review_reasons = []
        if change == "DELETED" or sem == "REMOVED" or not v3id:
            policy = "EXCLUDED_DELETED_OR_REMOVED"
            review_reasons.append("v2 label removed before v3")
        else:
            v2_scope_unchanged = (change in ("KEPT", "RENAMED") and sem in ("EXACT", "NAME_ONLY"))
            if not v2_scope_unchanged:
                review_reasons.append(f"v2_to_v3:{change}/{sem}")
            if v3id in V4_TO_V3_SPLIT:
                review_reasons.append("v4_split_ambiguous:c17s07->c17s07|c17s11")
                candidates = ["c17s07", "c17s11"]
            else:
                candidates = [v3id]
            v4_infos = [v4_rows_by_id[c] for c in candidates if c in v4_rows_by_id]
            if len(v4_infos) != len(candidates):
                review_reasons.append("missing_v4_mapping")
            for vi in v4_infos:
                if vi["inherit_policy_v4_to_v01"] != "INHERIT_ELIGIBLE":
                    review_reasons.append(vi["inherit_policy_v4_to_v01"])
            policy = "INHERIT_ELIGIBLE" if not review_reasons else "REVIEW_REQUIRED"
        v4_ids = "|".join(candidates)
        v01_ids = "|".join(dict.fromkeys(vi["v01_l2_id"] for vi in [v4_rows_by_id[c] for c in candidates if c in v4_rows_by_id]))
        v01_names = "|".join(dict.fromkeys(vi["v01_l2_name"] for vi in [v4_rows_by_id[c] for c in candidates if c in v4_rows_by_id]))
        rows.append({
            "v2_l2_id": v2id, "v2_l2_name": v2name,
            "v2_to_v3_change": change, "v2_to_v3_semantic_equivalence": sem,
            "v3_l2_id": v3id, "v3_l2_name": (r.get("v3_l2_name") or "").strip(),
            "v4_l2_id": v4_ids, "v01_l2_id": v01_ids, "v01_l2_name": v01_names,
            "inherit_policy": policy, "review_reasons": ";".join(dict.fromkeys(review_reasons)),
        })
    return rows


def assess_teacher_reuse(xwalk21_rows):
    ann_dir = ACTIVE / "phase72_teacher_multilabel/.tmp/ship/ann"
    by_v2 = {r["v2_l2_id"]: r for r in xwalk21_rows}
    anns = []
    for f in sorted(ann_dir.glob("*_teacher.jsonl")):
        for line in open(f, encoding="utf-8"):
            if line.strip():
                anns.append(json.loads(line))
    status_counter = collections.Counter()
    policy_counter = collections.Counter()
    unknown_labels = collections.Counter()
    primary_review_labels = collections.Counter()
    per_l1 = collections.defaultdict(lambda: collections.Counter())
    sec_policy = collections.Counter()
    for a in anns:
        status = a.get("classification_status")
        status_counter[status] += 1
        pt = a.get("primary_topic") or {}
        l2 = pt.get("l2") if isinstance(pt, dict) else None
        if status != "OK":
            policy_counter["NOT_OK_STATUS"] += 1
            continue
        if not l2:
            policy_counter["PRIMARY_L1_ONLY"] += 1
            per_l1[(pt or {}).get("l1") or "UNKNOWN"]["PRIMARY_L1_ONLY"] += 1
        elif l2 not in by_v2:
            unknown_labels[l2] += 1
            policy_counter["UNKNOWN_V2_LABEL"] += 1
        else:
            p = by_v2[l2]["inherit_policy"]
            policy_counter[p] += 1
            per_l1[l2.split("s")[0]][p] += 1
            if p != "INHERIT_ELIGIBLE":
                primary_review_labels[l2] += 1
        for st in a.get("secondary_topics") or []:
            sl2 = st.get("l2") if isinstance(st, dict) else None
            if sl2 and sl2 in by_v2:
                sec_policy[by_v2[sl2]["inherit_policy"]] += 1
            elif sl2:
                sec_policy["UNKNOWN_V2_LABEL"] += 1
    return {
        "source_annotations": "02_ACTIVE/phase72_teacher_multilabel/.tmp/ship/ann/*_teacher.jsonl",
        "total_annotations": len(anns),
        "unique_sample_ids": len({a.get("sample_id") for a in anns}),
        "taxonomy_version_in_annotations": dict(collections.Counter(a.get("taxonomy_version") for a in anns)),
        "classification_status": dict(status_counter),
        "primary_label_reuse_policy": dict(policy_counter),
        "primary_review_label_counts": dict(primary_review_labels.most_common()),
        "secondary_label_reuse_policy": dict(sec_policy),
        "per_v2_l1_policy": {k: dict(v) for k, v in sorted(per_l1.items())},
        "unknown_primary_labels": dict(unknown_labels),
        "note": "Counts only; no resident text or annotation records are written by this assessment.",
    }


def write_codebook(path: Path, taxonomy: dict):
    lines = [
        "# 居民政策诉求主题标签 Codebook（V0.1 实证基线）",
        "",
        f"- 版本：`{taxonomy['taxonomy_version']}`",
        f"- 来源：`{taxonomy['source_file']}`（SHA-256 `{taxonomy['source_sha256']}`）",
        f"- 结构：18 个一级领域 / {taxonomy['counts']['l2']} 个二级事项 / 0 个三级标签",
        "- 一级确认：L01 稳定 ID 保留，名称由“住房”统一为“住房及服务”；其余一级保持不变。",
        "- 编号说明：T001–T160 为稳定内部 ID，原始基线未使用 T022、T028，保持空缺。",
        "",
        "## 分类原则",
        "",
    ]
    lines += [f"{i+1}. {p}" for i, p in enumerate(taxonomy["principles"])]
    lines += [
        "",
        "## 处理方式统计",
        "",
        "| 处理方式 | 二级标签数 |",
        "|---|---:|",
    ]
    lines += [f"| {k} | {v} |" for k, v in taxonomy["l1_handling_counts"].items()]
    lines += ["", "| 实证状态 | 二级标签数 |", "|---|---:|"]
    lines += [f"| {k} | {v} |" for k, v in taxonomy["l1_empirical_status_counts"].items()]
    lines += ["", "## 一级与二级标签明细", ""]
    for l1 in taxonomy["l1"]:
        rows = [r for r in taxonomy["l2"] if r["l1_id"] == l1["l1_id"]]
        rename = f"（甲方确认更名：{l1['source_l1_name']} → {l1['l1_name']}，ID 不变）" if l1["source_l1_name"] != l1["l1_name"] else ""
        lines += [f"### {l1['l1_id']} {l1['l1_name']}{rename}", "", f"二级事项数：{len(rows)}", "",
                  "| 二级ID | 二级事项 | 定义与纳入范围 | 排除或转判范围 | 边界规则 | 处理方式 | 实证状态 |",
                  "|---|---|---|---|---|---|---|"]
        for r in rows:
            esc = lambda s: str(s).replace("|", "／").replace("\n", " ")
            lines.append(f"| {r['l2_id']} | {esc(r['l2_name'])} | {esc(r['definition'])} | {esc(r['exclusion_or_transfer'])} | {esc(r['boundary_rule_ids'])} | {esc(r['handling'])} | {esc(r['empirical_status'])} |")
        lines.append("")
    lines += ["## 一级边界判定规则（分类边界工作表）", "",
              "| 规则 | 领域组合 | 重叠次数（原表） | 测试情境 | 预期一级 | 预期二级 | 判定及相邻事项 |",
              "|---|---|---:|---|---|---|---|"]
    for b in taxonomy["boundary_rules"]:
        esc = lambda s: str(s).replace("|", "／").replace("\n", " ")
        lines.append(f"| {b['rule_id']} | {esc(b['topic_pair'])} | {esc(b['overlap_count_raw'])} | {esc(b['scenario'])} | {esc(b['expected_l1'])} | {esc(b['expected_l2'])} | {esc(b['decision_basis'])} |")
    lines.append("")
    path.write_text("\n".join(lines), encoding="utf-8")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--xlsx", default=str(ACTIVE81 / "01_takeover/source_files/居民政策诉求主题标签体系 V0.1.xlsx"))
    ap.add_argument("--out", default=str(ACTIVE81 / "02_taxonomy"))
    args = ap.parse_args()
    xlsx = Path(args.xlsx)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    l2, boundary = parse_excel(xlsx)
    xlsx_sha = sha256(xlsx)
    taxonomy = build_taxonomy(l2, boundary, xlsx_sha)
    x4, v4, v3 = build_crosswalk_v4_to_v01(taxonomy)
    x21 = build_crosswalk_v21_to_v01(None, x4)
    assessment = assess_teacher_reuse(x21)

    json.dump(taxonomy, open(out / "TAXONOMY_V01.json", "w", encoding="utf-8"), ensure_ascii=False, indent=2)
    write_csv(out / "BOUNDARY_RULES_V01.csv", taxonomy["boundary_rules"])
    write_csv(out / "CROSSWALK_V4_TO_V01.csv", x4)
    write_csv(out / "CROSSWALK_V21_TO_V01.csv", x21)
    json.dump(assessment, open(out / "TEACHER_REUSE_ASSESSMENT.json", "w", encoding="utf-8"), ensure_ascii=False, indent=2)
    write_codebook(out / "CODEBOOK_V01.md", taxonomy)
    counts = {
        "l1": len(taxonomy["l1"]), "l2": len(taxonomy["l2"]), "boundary_rules": len(taxonomy["boundary_rules"]),
        "crosswalk_v4_rows": len(x4), "crosswalk_v4_multi_source_targets": sorted({r["v01_l2_id"] for r in x4 if r["v01_source_count"] > 1}),
        "crosswalk_v21_rows": len(x21),
        "crosswalk_v21_inherit_eligible": sum(r["inherit_policy"] == "INHERIT_ELIGIBLE" for r in x21),
        "crosswalk_v21_review_required": sum(r["inherit_policy"] == "REVIEW_REQUIRED" for r in x21),
        "crosswalk_v21_excluded": sum(r["inherit_policy"] == "EXCLUDED_DELETED_OR_REMOVED" for r in x21),
        "v4_scope_adjusted": sorted(v4.get("l2_changes", {}).get("scope_adjusted", [])),
        "teacher_total": assessment["total_annotations"],
        "teacher_primary_policy": assessment["primary_label_reuse_policy"],
    }
    manifest = {
        "generated_at_utc": taxonomy["generated_at_utc"], "counts": counts,
        "outputs_sha256": {p.name: sha256(p) for p in sorted(out.iterdir()) if p.is_file() and p.name != "TAXONOMY_MANIFEST.json"},
        "source_sha256": xlsx_sha,
    }
    json.dump(manifest, open(out / "TAXONOMY_MANIFEST.json", "w", encoding="utf-8"), ensure_ascii=False, indent=2)
    print(json.dumps(counts, ensure_ascii=False, indent=2))
    print("teacher statuses", assessment["classification_status"])
    print("review primary labels", assessment["primary_review_label_counts"])
    print("wrote", out)


if __name__ == "__main__":
    main()
