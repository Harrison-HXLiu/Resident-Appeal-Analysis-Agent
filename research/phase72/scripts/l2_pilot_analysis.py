"""RADS Phase 7.2 / Gate L2/L3 — 教师试标与历史 V3 预测对照分析。

输出：
  TEACHER_VS_V3_COMPARISON.json     一致率、迁移矩阵、c17/c18 专项
  BOUNDARY_DISAGREEMENT_MATRIX.csv 边界冲突分布
  L3_TEACHER_SUPPORT.csv            三级教师确认支持量
"""
from __future__ import annotations

import json
from collections import Counter, defaultdict
from pathlib import Path

import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT")
K = ROOT / "02_ACTIVE/phase72_teacher_multilabel/03_teacher_annotation"
OUT = ROOT / "02_ACTIVE/phase72_teacher_multilabel/02_taxonomy"
OUT.mkdir(parents=True, exist_ok=True)

L1_NAME = {
    "c01": "住房", "c02": "城市规划建设与更新", "c03": "城市管理", "c04": "公用事业",
    "c05": "交通出行", "c06": "教育", "c07": "医疗", "c08": "社会保障与社会救助",
    "c09": "劳动就业与收入", "c10": "环境污染", "c11": "公共安全",
    "c12": "市场监管与消费维权", "c13": "金融理财", "c14": "文体旅游",
    "c15": "农业农村", "c16": "民政与社会事务", "c17": "政务服务", "c18": "其他/综合",
}


def main() -> None:
    rows = []
    for f in sorted((K / "output").glob("batch_*_teacher.jsonl")):
        rows += [json.loads(x) for x in f.read_text(encoding="utf-8").splitlines() if x.strip()]
    mp = pd.read_parquet(K / "sample_id_mapping.parquet")
    v3 = {r["sample_id"]: r for _, r in mp.iterrows()}

    ok = [r for r in rows if r["classification_status"] == "OK"]
    agree_l1 = agree_l2 = n_l2 = 0
    migrations = Counter()
    l1_conf = defaultdict(Counter)
    l3_support = Counter()
    l3_l2 = {}

    for r in ok:
        sid = r["sample_id"]
        old = v3.get(sid)
        p = r["primary_topic"]
        new_l1, new_l2, new_l3 = p["l1"], p["l2"], p["l3"]
        if new_l3:
            l3_support[new_l3] += 1
            l3_l2[new_l3] = new_l2
        if old is None:
            continue
        old_l1, old_l2 = old["l1_id"], old["l2_id"]
        if new_l1 == old_l1:
            agree_l1 += 1
        else:
            migrations[(old_l1, new_l1)] += 1
        l1_conf[old_l1][new_l1] += 1
        if new_l2 and old_l2:
            n_l2 += 1
            if new_l2 == old_l2:
                agree_l2 += 1

    # c17 / c18 专项
    c17_old = [r for r in ok if v3.get(r["sample_id"]) is not None
               and v3[r["sample_id"]]["l1_id"] in ("c17", "c18")]
    c17_mig = Counter()
    for r in c17_old:
        o = v3[r["sample_id"]]["l1_id"]
        n = r["primary_topic"]["l1"]
        c17_mig[(o, n)] += 1

    comp = {
        "n_annotated": len(rows),
        "n_ok": len(ok),
        "n_unknown_or_refused": len(rows) - len(ok),
        "l1_agreement_with_v3": round(agree_l1 / len(ok), 4),
        "l2_agreement_with_v3": round(agree_l2 / max(1, n_l2), 4),
        "l2_comparable_n": n_l2,
        "top_migrations": [{"from": a, "from_name": L1_NAME.get(a, a),
                            "to": b, "to_name": L1_NAME.get(b, b), "n": n}
                           for (a, b), n in migrations.most_common(20)],
        "c17_c18_special": {
            "n_old_c17_c18": len(c17_old),
            "migrations": [{"from": a, "to": b, "to_name": L1_NAME.get(b, b), "n": n}
                           for (a, b), n in c17_mig.most_common()],
        },
        "caveat": "对照仅用于发现迁移方向；V3 为模型预测，不是真值；不能据此计算准确率",
        "generated_at": pd.Timestamp.now().isoformat(),
    }
    (OUT / "TEACHER_VS_V3_COMPARISON.json").write_text(
        json.dumps(comp, ensure_ascii=False, indent=2), encoding="utf-8")

    # 边界冲突分布
    b_rows = []
    for r in rows:
        if r["boundary_conflict"]:
            b_rows.append({"sample_id": r["sample_id"], "primary_l1": r["primary_topic"]["l1"],
                           "primary_l2": r["primary_topic"]["l2"],
                           "confidence": r["confidence_level"],
                           "needs_review": r["needs_review"],
                           "evidence_summary": r["evidence_summary"][:120]})
    pd.DataFrame(b_rows).to_csv(OUT / "BOUNDARY_DISAGREEMENT_MATRIX.csv",
                                index=False, encoding="utf-8-sig")

    # 三级教师支持
    l3 = [{"l3_id": k, "parent_l2": l3_l2[k], "teacher_confirmed": v}
          for k, v in sorted(l3_support.items(), key=lambda x: -x[1])]
    pd.DataFrame(l3).to_csv(OUT / "L3_TEACHER_SUPPORT.csv", index=False, encoding="utf-8-sig")

    print("L1 agreement", comp["l1_agreement_with_v3"], "| L2 agreement", comp["l2_agreement_with_v3"])
    print("top migrations:")
    for m in comp["top_migrations"][:8]:
        print(f"  {m['from_name']} -> {m['to_name']}: {m['n']}")
    print("c17/c18 special n=", len(c17_old))
    for m in comp["c17_c18_special"]["migrations"][:8]:
        print(f"  {m['from']} -> {m['to_name']}: {m['n']}")
    print("boundary conflicts:", len(b_rows), "| L3 with teacher support:", len(l3))


if __name__ == "__main__":
    main()
