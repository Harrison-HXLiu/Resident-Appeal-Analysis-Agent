"""Deterministic Phase 9.0 national report renderer (pure Python stdlib only).

Given the same factpack JSON and template version, render_report produces
byte-identical content (generated_at = factpack built_at; report_id from sha256).
Corner brackets 「...」 are reserved EXCLUSIVELY for verified public semantic phrases
listed in factpack['allowed_public_phrases'].
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from pathlib import Path
from typing import Any

TEMPLATE_VERSION = "national-report-v9.0.0"
REPORT_SCHEMA = "rads-phase9-national-report-v1"
PALETTE = ["#2f5b88", "#4e8da6", "#d89b3c", "#7b9e6b", "#b85c5c", "#7a6aa8", "#c47f4e", "#5a8f7b"]
HEATMAP_IDS = {
    "city_size": "fig5_size_heatmap",
    "economic": "fig6_gdp_heatmap",
    "income": "fig7_income_heatmap",
    "industry": "fig8_industry_heatmap",
    "population": "fig10_population_heatmap",
    "region": "fig11_region_heatmap",
}
DIM_SECTION_TITLES = {
    "city_size": "（一）城市规模维度：不同规模城市的诉求差异",
    "economic": "（二）经济发展水平维度：不同经济发展水平城市的诉求差异",
    "income": "（三）居民富裕程度维度：不同居民收入水平城市的诉求差异",
    "industry": "（四）产业结构维度：不同产业结构城市的诉求差异",
    "population": "（五）人口结构维度：不同人口结构城市的诉求差异",
    "region": "（六）区域位置维度：不同区域城市的诉求差异",
}
PLATFORM_SOURCE_CAVEAT = "发布包聚合表无平台来源维度，无法直接剔除平台结构效应，因此跨期比较同时给出固定连续城市对照组序列"


def fmt1(x: Any) -> str:
    return f"{float(x):.1f}"


def fmt2(x: Any) -> str:
    return f"{float(x):.2f}"


def pct1(x: Any) -> str:
    return f"{float(x):.1f}%"


def istr(x: Any) -> str:
    return str(int(round(float(x))))


def pp_diff(a: Any, b: Any) -> float:
    """Difference in percentage points computed before rounding (a minus b)."""
    return round(float(a) - float(b), 4)


def pp_word(v: Any) -> str:
    """Directional difference text in Chinese, never prints a negative minus inside （差...）."""
    x = float(v or 0.0)
    if abs(x) < 0.05:
        return "基本持平（差值0.0个百分点）"
    return f"高{fmt1(x)}个百分点" if x > 0 else f"低{fmt1(abs(x))}个百分点"


def han_of_text(text: str) -> int:
    return len(re.findall(r"[一-鿿]", text))


def compute_han_char_count(blocks: list[dict]) -> int:
    return sum(han_of_text(str(b.get("text", ""))) for b in blocks if b.get("type") == "p")


def compute_non_space_char_count(blocks: list[dict]) -> int:
    return sum(len(re.sub(r"\s+", "", str(b.get("text", "")))) for b in blocks if b.get("type") == "p")


def canonical_factpack_sha256(factpack: dict) -> str:
    obj = {k: v for k, v in factpack.items() if k != "factpack_sha256"}
    raw = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _clean_def(s: str) -> str:
    return str(s or "").strip().rstrip("。；;").replace("「", "").replace("」", "")


def _argmax_year(values: list[float], years: list[str]) -> str:
    if not values:
        return ""
    idx = max(range(len(values)), key=lambda i: values[i])
    return years[idx] if idx < len(years) else str(idx)


def _argmin_year(values: list[float], years: list[str]) -> str:
    if not values:
        return ""
    idx = min(range(len(values)), key=lambda i: values[i])
    return years[idx] if idx < len(years) else str(idx)


def describe_series_shape(values: list[float]) -> str:
    if len(values) < 2:
        return "可比年份序列较短，仅作单点观察"
    diffs = [values[i + 1] - values[i] for i in range(len(values) - 1)]
    n_up = sum(1 for d in diffs if d > 0)
    n_dn = sum(1 for d in diffs if d < 0)
    if n_dn == 0 and n_up > 0:
        return "相邻年份总体呈上升或持平走势"
    if n_up == 0 and n_dn > 0:
        return "相邻年份总体呈下降或持平走势"
    return f"呈阶段性波动（相邻年份上升{n_up}次、下降{n_dn}次）"


def period_title(period: str, period_label_text: str) -> str:
    if period == "all":
        return "全部历史观察期全国居民政策诉求研究报告"
    m = re.match(r"^(\d{4})-(ALL|H1)$", period)
    if not m:
        return f"{period_label_text}全国居民政策诉求研究报告"
    y, wt = m.group(1), m.group(2)
    return f"{y}年全国居民政策诉求研究报告" if wt == "ALL" else f"{y}年上半年全国居民政策诉求研究报告"


def window_time_text(period: str) -> str:
    if period == "all":
        return "发布包全部观察季度（2005年9月至2026年11月范围内的索引季度）"
    m = re.match(r"^(\d{4})-(ALL|H1)$", period)
    if re.fullmatch(r"\d{4}-Q[1-4]",period):
        end = int(period[-1])*3
        return f"{period[:4]}年{end-2}月—{end}月（{period[-2:]}）"
    if not m:
        return period
    return f"{m.group(1)}年1月—12月（Q1—Q4季度）" if m.group(2) == "ALL" else f"{m.group(1)}年1月—6月（Q1+Q2季度）"


def _trend_view(factpack: dict, period: str) -> dict[str, Any]:
    """Pure-stdlib period-specific trend view from cached factpack matrices."""
    wt = period.split("-")[-1] if period != "all" else "ALL"
    base = factpack["trend_by_window_type"][wt]
    years = list(base["years"])
    den_by_y = {y: base["denominator_by_year"][y] for y in years}
    coh = base["cohort"]
    cden_by_y = {y: coh["denominator_by_year"][y] for y in years}
    bp = factpack["by_period"].get(period) or factpack["by_period"][factpack["default_period"]]
    ov = bp["overview"]
    l1_names = factpack["taxonomy"]["l1_names"]

    def idx_mat(mat, key):
        return {row[key]: row["by_year"] for row in mat}

    l1_full = idx_mat(base["l1_year_matrix"], "l1_id")
    l2_full = idx_mat(base["l2_year_matrix"], "l2_id")
    cl1_full = idx_mat(coh["l1_cohort_matrix"], "l1_id")
    cl2_full = idx_mat(coh["l2_cohort_matrix"], "l2_id")

    l1_series = []
    for r in ov["top10_l1"]:
        lid = r["l1_id"]
        vals = [l1_full[lid][y]["share_pct"] for y in years]
        l1_series.append({
            "l1_id": lid, "name": r["l1_name"], "l1_name": r["l1_name"],
            "values_pct": vals,
            "values_count": [l1_full[lid][y]["count"] for y in years],
            "cohort_values_pct": [cl1_full[lid][y]["share_pct"] for y in years],
            "start_share_pct": vals[0], "end_share_pct": vals[-1],
            "change_pp": round(vals[-1] - vals[0], 4),
        })
    top3_l2_series = []
    for r in ov["top_l2_overall"]:
        tid = r["l2_id"]
        vals = [l2_full[tid][y]["share_pct"] for y in years]
        top3_l2_series.append({
            "name": r["l2_name"], "l2_name": r["l2_name"], "l2_id": tid,
            "l1_id": r["l1_id"], "l1_name": r["l1_name"],
            "values_pct": vals,
            "values_count": [l2_full[tid][y]["count"] for y in years],
            "cohort_values_pct": [cl2_full[tid][y]["share_pct"] for y in years],
            "denominator_by_year": [den_by_y[y] for y in years],
            "cohort_denominator_by_year": [cden_by_y[y] for y in years],
            "start_share_pct": vals[0], "end_share_pct": vals[-1],
            "change_pp": round(vals[-1] - vals[0], 4),
        })

    # Internal L1 shifts for all top10 L1 (core uses first 4; optional pool uses 5-10 & secondary movers)
    l2_by_l1: dict[str, list[dict]] = {}
    for row in base["l2_year_matrix"]:
        l2_by_l1.setdefault(row["l1_id"], []).append(row)
    y0, y1 = years[0], years[-1]
    internal_shifts = []
    for r in ov["all_l1"][:10]:
        lid = r["l1_id"]
        children = l2_by_l1.get(lid, [])
        eligible = [x for x in children if x["by_year"].get(y0, {}).get("share_pct", 0.0) >= 0.5]
        changes = []
        for x in eligible:
            s0 = x["by_year"][y0]["share_pct"]
            s1 = x["by_year"][y1]["share_pct"]
            changes.append({
                "l2_id": x["l2_id"], "l2_name": x["l2_name"], "l1_id": lid,
                "start_share_pct": s0, "end_share_pct": s1, "change_pp": round(s1 - s0, 4),
                "start_count": x["by_year"][y0]["count"], "end_count": x["by_year"][y1]["count"],
            })
        risers = sorted(changes, key=lambda d: (-d["change_pp"], d["l2_id"]))
        fallers = sorted(changes, key=lambda d: (d["change_pp"], d["l2_id"]))
        internal_shifts.append({
            "l1_id": lid, "l1_name": l1_names.get(lid, lid),
            "baseline_year": y0, "end_year": y1,
            "total_child_l2_n": len(children), "eligible_child_l2_n": len(eligible),
            "filter_rule": "仅纳入基期占全国有效分类留言比重≥0.5%的二级事项，避免极小基数噪声",
            "largest_increase": risers[0] if risers else None,
            "largest_decrease": fallers[0] if fallers else None,
            "top3_risers": risers[:3], "top3_fallers": fallers[:3],
        })

    return {
        "period": period,
        "window_type": wt,
        "window_label": base["window_label"],
        "years": years,
        "denominator_by_year": [den_by_y[y] for y in years],
        "cohort_denominator_by_year": [cden_by_y[y] for y in years],
        "l1_series": l1_series,
        "top5_l1_series": l1_series[:5],
        "top3_l2_series": top3_l2_series,
        "internal_l1_shifts": internal_shifts,
        "fixed_cohort": {
            "definition": coh["definition"],
            "cohort_city_count": coh["cohort_city_count"],
            "cohort_city_ids": coh["cohort_city_ids"],
            "denominator_by_year": cden_by_y,
        },
        "coverage_by_year": {y: base["coverage_by_year"][y] for y in years},
        "excluded_years": base["excluded_years"],
        "coverage_warnings": base["coverage_warnings"],
        "l2_all_series": base["l2_year_matrix"],
    }


_VISIBLE_TOKEN_MAP = [
    ("（topic_ok_rows）", ""),
    ("topic_ok_rows", "有效分类留言"),
    ("region_official", "四大地区归属"),
    ("reporting_region", "历史地理分区"),
    ("official_published", "官方公布值"),
    ("derived_same_year_official", "同年推算值"),
    ("extra.cutpoints", "上方分类标准表"),
    ("extra.fixed_cohort_values_pct", "对照组占比表"),
    ("l1_shares_pooled_pct", "组内合并占比"),
    ("share_of_scope_classified_pct", "组占全部有效留言比例"),
    ("share_of_all_classified_pct", "组占全部有效留言比例"),
    ("sample_n", "抽样样本量"),
    ("support_in_l2_sample_share", "样本中含该表述的比例"),
    ("support_in_sample_share", "聚类簇占比"),
    ("paid_api_used=false", "未调用外部大模型"),
    ("paid_api_used为false", "未调用外部大模型"),
    ("paid_api_used", "外部接口调用标记"),
    ("city_quarter_index", "城市-季度索引"),
    ("city.parquet", "城市汇总表"),
    ("index_messages_rows", "索引报告消息数"),
    ("index_topic_ok_rows", "索引有效分类留言数"),
    ("reply_date_present_rows", "含回复日期记录数"),
    ("cohort", "对照组"),
    ("pooled", "合并"),
    ("topic_ok", "有效分类"),
    ("该L1", "该一级领域"),
    ("各L1", "各一级领域"),
    ("L1内", "一级领域内"),
    ("messages合计", "报告消息数合计"),
    ("messages口径", "报告消息数口径"),
]


def _clean_visible(s: Any) -> Any:
    if not isinstance(s, str):
        return s
    t = s
    for a, b in _VISIBLE_TOKEN_MAP:
        if a in t:
            t = t.replace(a, b)
    t = t.replace("对照组 对照", "对照组序列").replace("对照组对照", "对照组序列")
    t = t.replace(" 对照组", "对照组").replace("对照组 ", "对照组")
    t = t.replace("统计可用记录（符合统计纳入规则的记录）", "统计可用记录（符合统计纳入规则的记录）")
    return t


def _sanitize_block(b: dict) -> dict:
    if not isinstance(b, dict):
        return b
    t = b.get("type")
    if t in ("p", "note", "h1", "h2", "h3", "meta"):
        if isinstance(b.get("text"), str):
            b = dict(b, text=_clean_visible(b["text"]))
    elif t == "table":
        b = dict(b)
        if isinstance(b.get("title"), str):
            b["title"] = _clean_visible(b["title"])
        if isinstance(b.get("note"), str):
            n = _clean_visible(b["note"])
            b["note"] = n if "分母" in n else n + "（占比指标的分母见本表及对应正文说明）"
        b["columns"] = [dict(c, label=_clean_visible(c.get("label"))) for c in (b.get("columns") or []) if isinstance(c, dict)]
        b["rows"] = [
            {k: (_clean_visible(v) if isinstance(v, str) else v) for k, v in row.items()}
            if isinstance(row, dict) else row
            for row in (b.get("rows") or [])
        ]
    elif t == "chart":
        c = b.get("chart")
        if isinstance(c, dict):
            c2 = dict(c)
            if isinstance(c2.get("title"), str):
                c2["title"] = _clean_visible(c2["title"])
            if isinstance(c2.get("note"), str):
                c2["note"] = _clean_visible(c2["note"])
            c2["labels"] = [_clean_visible(x) for x in (c2.get("labels") or [])]
            b = dict(b, chart=c2)
    return b


def _sanitize_block_list(vb: list[dict]) -> list[dict]:
    return [_sanitize_block(b) for b in vb]


class _Composer:
    """Builds fixed report blocks and variant paragraph slots from factpack facts."""

    def __init__(self, factpack: dict, period: str, taxonomy_path: Path | None = None):
        self.fp = factpack
        self.period = period
        self.period_label = str(factpack["by_period"][period]["period_label"])
        if "taxonomy" in factpack:
            self.tax = factpack["taxonomy"]
        elif taxonomy_path is not None:
            import yaml  # lazy fallback only when factpack lacks embedded taxonomy

            raw = yaml.safe_load(Path(taxonomy_path).read_text(encoding="utf-8"))
            l1_names, l2_meta, l1_children, l1_ids = {}, {}, {}, []
            for e in raw["labels"]:
                lid = str(e["label_id"]).split("_", 1)[0]
                l1_ids.append(lid)
                l1_names[lid] = str(e["name"])
                l1_children[lid] = []
                for s in e["secondary"]:
                    t = str(s["l2_id"])
                    l2_meta[t] = {"l2_id": t, "l2_name": str(s["l2_name"]), "l1_id": lid, "l1_name": str(e["name"]), "definition": str(s.get("l2_definition") or "")}
                    l1_children[lid].append(t)
            self.tax = {"l1_ids": sorted(l1_ids), "l1_names": l1_names, "l2_meta": l2_meta, "l1_children": l1_children}
        else:
            raise ValueError("factpack has no taxonomy and taxonomy_path was not supplied")

        self.l1_ids = list(self.tax["l1_ids"])
        self.l1_names = dict(self.tax["l1_names"])
        self.l2_meta = self.tax["l2_meta"]
        self.bp = factpack["by_period"][period]
        self.ov = self.bp["overview"]
        self.six = self.bp["six_dim_structure"]
        self.dims = self.six["dimensions"]
        self.dims_by_key = {d["key"]: d for d in self.dims}
        self.rc = self.six["resource_comparison"]

        # Period-specific trend view computed purely from cached factpack matrices (pure stdlib)
        self.trend = _trend_view(factpack, period)
        self.sem = factpack.get("semantic_by_l2", {})
        self.allowed_phrases = set(factpack.get("allowed_public_phrases", []))
        self.den_rec = factpack.get("denominator_reconciliation", {})
        self.nat_ctx = factpack.get("national_context", {})
        self.resp = factpack.get("response_context", {})
        self.fp_sha = canonical_factpack_sha256(factpack)

        self.core: list[tuple[str | None, dict]] = []
        self.named_anchors: dict[str, str] = {}
        self.chart_counter = 0
        self.used_phrases_by_l2: dict[str, set[str]] = {}
        self.use_slots = False
        self.core_phrases: set[str] = set()

    # ----- block helpers -----
    def _push(self, block: dict, anchor_name: str | None = None) -> None:
        tag = f"p_{len(self.core)}" if block.get("type") == "p" else None
        self.core.append((tag, block))
        if anchor_name and tag:
            self.named_anchors[anchor_name] = tag

    def _p(self, text: str, anchor_name: str | None = None) -> None:
        if self.use_slots:
            self.core.append((None, {"type": "_p_slot", "text": text, "anchor_name": anchor_name}))
            return
        self._push({"type": "p", "text": text}, anchor_name=anchor_name)

    def _note(self, text: str) -> None:
        t = str(text).strip()
        self._push({"type": "note", "text": t if t.startswith("注：") else f"注：{t}"})

    def _h2(self, text: str) -> None:
        self._push({"type": "h2", "text": text})

    def _h3(self, text: str) -> None:
        self._push({"type": "h3", "text": text})

    def _chart(self, cid: str, kind: str, core_title: str, unit: str, labels: list[str], series: list[dict], note: str, extra: dict | None = None, x_label: str | None = None) -> None:
        self.chart_counter += 1
        chart = {
            "id": cid,
            "title": f"图{self.chart_counter} {core_title}",
            "kind": kind,
            "unit": unit,
            "labels": list(labels),
            "series": series,
            "note": note,
            "extra": extra or {},
        }
        if x_label is not None:
            chart["x_label"] = x_label
        self._push({"type": "chart", "chart": chart})

    def _table(self, title: str, columns: list[tuple[str, str]], rows: list[dict[str, Any]], note: str) -> None:
        self._push({
            "type": "table",
            "title": title,
            "columns": [{"key": k, "label": l} for k, l in columns],
            "rows": rows,
            "note": note if ("分母" in note) else f"{note}（占比指标的分母见本表及对应正文说明）",
        })

    # ----- semantic helpers -----
    def sem_entry(self, l2_id: str) -> dict | None:
        se = self.sem.get(l2_id)
        if se and se.get("covered") and se.get("display_phrases"):
            return se
        return None

    def phrase_share_pct(self, se: dict, phrase: str) -> float | None:
        det = (se.get("display_phrase_details") or {}).get(phrase)
        if det and det.get("support_in_l2_sample_share_pct") is not None:
            return float(det["support_in_l2_sample_share_pct"])
        for issue in se.get("concrete_issues", []):
            if issue.get("phrase") == phrase and issue.get("support_in_l2_sample_share") is not None:
                return round(float(issue["support_in_l2_sample_share"]) * 100.0, 4)
        return None

    def cite_phrases_clause(self, l2_id: str, max_phrases: int = 2, avoid_used: bool = True) -> tuple[str, list[str]]:
        """Return clause citing verified phrases with sample n and phrase-containment share."""
        se = self.sem.get(l2_id)
        if not se or not se.get("covered"):
            return "", []
        candidates = [p for p in se.get("display_phrases", []) if p in self.allowed_phrases]
        # Extend with other clean verified primary issues (also in allowed_public_phrases)
        for issue in se.get("concrete_issues", []):
            ph = issue.get("phrase")
            if ph in self.allowed_phrases and ph not in candidates:
                candidates.append(ph)
        if avoid_used:
            used = self.used_phrases_by_l2.get(l2_id, set())
            candidates = [p for p in candidates if p not in used and p not in self.core_phrases]
        else:
            candidates = [p for p in candidates if p not in self.core_phrases]
        chosen: list[str] = []
        for p in candidates:
            if self.phrase_share_pct(se, p) is None:
                continue
            if any(p in q or q in p for q in chosen):
                continue
            chosen.append(p)
            if len(chosen) >= max_phrases:
                break
        if not chosen:
            return "", []
        self.used_phrases_by_l2.setdefault(l2_id, set()).update(chosen)
        n_s = istr(se["sample_n"])
        segs = [f"「{p}」（{fmt1(self.phrase_share_pct(se, p))}%）" for p in chosen]
        clause = (
            f"在{self.l2_meta.get(l2_id, {}).get('l2_name', se.get('l2_name', ''))}的公开分层抽样样本（n={n_s}）中，"
            f"按“样本中含该表述的比例”统计（分母为该事项抽样样本量），{ '、'.join(segs) }等短表述的出现比例相对较高"
        )
        if se.get("low_silhouette_flag"):
            clause += "（该事项聚类轮廓系数偏低，短语仅作软语义方向参考）"
        return clause, chosen

    # ----- pooled share unrounded helper -----
    def group_pooled_unrounded(self, group: dict, l1_id: str) -> float:
        cnt = group.get("l1_counts", {}).get(l1_id, 0)
        den = group.get("group_l1_count_sum") or group.get("topic_ok_rows") or 0
        return (float(cnt) / float(den) * 100.0) if den else 0.0

    # ----- Section A: title, meta, abstract -----
    def _build_title_and_abstract(self, cl: int) -> None:
        title = period_title(self.period, self.period_label)
        fp_meta = self.fp
        self._push({"type": "h1", "text": title})
        meta_items = [
            {"label": "统计时段", "value": f"{self.period_label}（{window_time_text(self.period)}；有效分类留言 {istr(self.ov['total_classified'])} 条）"},
            {"label": "数据版本", "value": str(self.fp.get("release_id", ""))},
            {"label": "标签体系", "value": f"{len(self.l1_ids)}个一级领域/{len(self.l2_meta)}项二级事项（V0.2正式标签）"},
            {"label": "字数统计说明", "value": "正文字数按全部正文段落统计汉字数与剔除空白后的字符数，不含标题、表格、图注与元信息"},
            {"label": "生成方式", "value": "确定性统计与模板生成（未调用外部大模型API）"},
            {"label": "城市属性底表版本", "value": str(fp_meta.get("city_master_version", ""))},
            {"label": "事实包哈希前12位", "value": self.fp_sha[:12]},
            {"label": "内容生成时点", "value": str(fp_meta.get("built_at", ""))},
        ]
        self._push({"type": "meta", "items": meta_items})

        self._h2("摘要")
        top10 = self.ov["top10_l1"]
        top3l2 = self.ov["top_l2_overall"]
        denom = self.ov["denominator_used"] or 1
        l123 = top10[:3]
        l123_txt = "、".join(f"{r['l1_name']}（{fmt1(r['share_pct'])}%）" for r in l123)
        top3_l2_cnt_sum = sum(r["count"] for r in top3l2)
        top3_l2_sum_pct = top3_l2_cnt_sum / denom * 100.0
        l2_names_sum = "、".join(f"{r['l2_name']}（{fmt1(r['share_overall_pct'])}%）" for r in top3l2)
        p1 = (
            f"{self.period_label}，全国可比口径有效分类留言为{istr(self.ov['total_classified'])}条，覆盖{self.ov['cities_with_classified_rows']}个有有效分类留言的城市。"
            f"从一级领域看，{l123_txt}位居前列，前五位领域合计占{fmt1(self.ov['top5_share_sum_pct'])}%，前十大领域合计占{fmt1(self.ov['top10_share_sum_pct'])}%，"
            f"其余领域合计占{fmt1(self.ov['other_beyond_top10_share_pct'])}%。从二级事项看，本期全国占比最高的三项二级事项依次为{l2_names_sum}，"
            f"三者合计占同期全部有效分类留言的{fmt1(top3_l2_sum_pct)}%，构成观察本期具体诉求内容的首要窗口。"
        )
        self._p(p1, anchor_name="abs_1")

        # Computed overall L2 riser/faller over comparable trend window (baseline >= 0.5%)
        wt = self.trend["window_type"]
        base_tr = self.fp["trend_by_window_type"][wt]
        years = self.trend["years"]
        y0, y1 = years[0], years[-1]
        l2mat = self.trend["l2_all_series"]
        cand = []
        for row in l2mat:
            s0 = row["by_year"][y0]["share_pct"]
            s1 = row["by_year"][y1]["share_pct"]
            if s0 >= 0.5:
                cand.append((round(s1 - s0, 4), row["l2_name"], s0, s1, row["l2_id"]))
        cand.sort(key=lambda x: (-x[0], x[4]))
        riser = cand[0] if cand else None
        faller = cand[-1] if cand else None
        dims_sorted = sorted(self.dims, key=lambda d: (-d["descriptive_spread"], d["key"]))
        d_top1, d_top2 = dims_sorted[0], dims_sorted[1]
        if riser and faller:
            trend_sentence = (
                f"在{y0}—{y1}年可比窗口（{self.trend['window_label']}）内，按基期占比不低于0.5%的事项衡量，"
                f"{riser[1]}占比由{fmt1(riser[2])}%变为{fmt1(riser[3])}%（变动{fmt1(riser[0])}个百分点），"
                f"{faller[1]}由{fmt1(faller[2])}%变为{fmt1(faller[3])}%（变动{fmt1(faller[0])}个百分点）；"
                f"由于同期城市覆盖与平台活跃度持续变化，上述长期位移属于全样本结构现象，需结合固定连续城市对照审慎理解。"
            )
        else:
            trend_sentence = f"在{y0}—{y1}年可比窗口内，长期趋势需结合窗口口径与固定连续城市对照共同判断。"
        p2 = (
            f"{trend_sentence}"
            f"城市结构对照显示，按前6位一级领域组内占比平均极差衡量，{d_top1['label']}（{fmt1(d_top1['descriptive_spread'])}个百分点）"
            f"与{d_top2['label']}（{fmt1(d_top2['descriptive_spread'])}个百分点）的描述性组间差异相对突出；"
            f"但各组留言量与城市样本覆盖并不相同，所有结构差异均为描述性相关关系，不构成因果推断，也不直接等同于全体居民的问题发生率。"
        )
        self._p(p2, anchor_name="abs_2")

    # ----- Section B1: top10 L1 & top3 L2 per L1 -----
    def _build_top_overall(self, cl: int) -> None:
        self._h2("一、居民政策诉求总体分析")
        self._h3("（一）全国居民政策诉求十大问题")
        denom = self.ov["denominator_used"] or 1
        total_ok = self.ov["total_classified"]
        l1_sum = self.ov["l1_count_sum"]
        l2_sum = self.ov["l2_count_sum"]
        self._note(
            f"本期一级领域占比分母为{self.period_label}城市-季度索引内的有效分类留言（topic_ok_rows）{istr(total_ok)}条；"
            f"一级聚合表messages合计{istr(l1_sum)}条、二级聚合表messages合计{istr(l2_sum)}条，三者同范围勾稽一致。"
        )

        top10 = self.ov["top10_l1"]
        self._chart(
            "fig1_top_l1", "barh", "全国居民政策诉求十大一级领域分布", "%",
            [r["l1_name"] for r in top10],
            [{"name": "占同期有效分类留言比例", "values": [round(r["share_pct"], 4) for r in top10], "color": "#2f5b88"}],
            f"分母为本期全部有效分类留言（topic_ok_rows）{istr(total_ok)}条；各柱数值为该一级领域有效分类留言数除以该分母得到的百分比，完整18个一级领域合计约100%。",
            extra={"l1_ids": [r["l1_id"] for r in top10], "counts": [r["count"] for r in top10], "denominator_rows": total_ok, "full_l1_count": len(self.l1_ids)},
            x_label="占同期有效分类留言比例（%）",
        )
        # Add l1_id_or_l1_id per series not needed for single series barh; store in extra
        rows1 = [{"rank": str(r["rank"]), "l1_name": r["l1_name"], "count": str(r["count"]), "share": pct1(r["share_pct"])} for r in top10]
        other_n_l1 = max(0, len(self.l1_ids) - len(top10))
        rows1.append({
            "rank": "—",
            "l1_name": "其他领域",
            "count": str(self.ov["other_beyond_top10_count"]),
            "share": pct1(self.ov["other_beyond_top10_share_pct"]),
        })
        self._table(
            "全国居民政策诉求前十位一级领域及其他领域分布",
            [("rank", "排名"), ("l1_name", "一级领域"), ("count", "留言数量（条）"), ("share", "占比")],
            rows1,
            f"分母为本期全部有效分类留言{istr(total_ok)}条；“其他领域”为第11至第{len(self.l1_ids)}位共{other_n_l1}个一级领域的合计，使表格各行留言数之和等于本期分母、占比合计约100%（四舍五入存在尾差）。",
        )

        r1, r2 = top10[0], top10[1]
        top5_sum, top10_sum = self.ov["top5_share_sum_pct"], self.ov["top10_share_sum_pct"]
        gap12 = pp_diff(r1["share_pct"], r2["share_pct"])
        gap56 = pp_diff(top10[4]["share_pct"], top10[5]["share_pct"]) if len(top10) >= 6 else 0.0
        conc_p = (
            f"{self.period_label}十大一级领域合计占全部有效分类留言的{fmt1(top10_sum)}%，前五位领域合计占{fmt1(top5_sum)}%，"
            f"第{len(top10)}位领域之后其余领域合计占{fmt1(self.ov['other_beyond_top10_share_pct'])}%，说明诉求表达在头部领域具有较高集中度，"
            f"但非头部领域仍保留相当份额。排名相邻领域的份额落差并不均匀：第1位{r1['l1_name']}与第2位{r2['l1_name']}相差{fmt1(gap12)}个百分点，"
            f"第5位{top10[4]['l1_name']}与第6位{top10[5]['l1_name']}相差{fmt1(gap56)}个百分点。"
            f"分母均为本期有效分类留言{istr(denom)}条，上述集中度反映平台收录留言的领域分布，不直接代表各类社会问题在现实中的发生频率。"
        )
        self._p(conc_p, anchor_name="conc")

        # Data-driven tiers from top adjacent share gaps among first 11 ranks
        all_l1 = self.ov["all_l1"]
        ncut = min(11, len(all_l1) - 1)
        gaps = [(all_l1[i]["share_pct"] - all_l1[i + 1]["share_pct"], i + 1) for i in range(ncut)]
        chosen_cuts = sorted(sorted(gaps, key=lambda x: (-x[0], x[1]))[:2], key=lambda x: x[1])
        c1, c2 = chosen_cuts[0][1], chosen_cuts[1][1]

        def _tier_sum(items: list[dict]) -> float:
            return sum(x["count"] for x in items) / denom * 100.0 if denom else 0.0

        t1_items, t2_items, t3_items = all_l1[:c1], all_l1[c1:c2], all_l1[c2:]
        t1_sum, t2_sum, t3_sum = _tier_sum(t1_items), _tier_sum(t2_items), _tier_sum(t3_items)
        t1_names = "、".join(r["l1_name"] for r in t1_items[:4]) + (f"等{len(t1_items)}个领域" if len(t1_items) > 4 else "")
        t2_names = "、".join(r["l1_name"] for r in t2_items[:4]) + (f"等{len(t2_items)}个领域" if len(t2_items) > 4 else "")
        tier_p = (
            f"按相邻排名占比落差划分层次，第1至第{c1}位（{t1_names}）合计占{fmt1(t1_sum)}%，构成第一层次；"
            f"第{c1 + 1}至第{c2}位（{t2_names}）合计占{fmt1(t2_sum)}%，构成第二层次；"
            f"第{c2 + 1}至第{len(all_l1)}位其余领域合计占{fmt1(t3_sum)}%，构成覆盖面较广的第三层次。"
            f"层次之间最大的两处相邻份额落差分别出现在第{c1}位与第{c1 + 1}位之间（相差{fmt1(chosen_cuts[0][0])}个百分点）"
            f"以及第{c2}位与第{c2 + 1}位之间（相差{fmt1(chosen_cuts[1][0])}个百分点）。"
        )
        if cl == 0:
            tier_p += (
                f"这种层次结构提示，对全国居民政策诉求的观察既需要抓住头部领域的共性议题，"
                f"也需要看到第三层次众多细分领域中与日常生活密切相关的具体事项，避免以单一头部领域概括全部民生需求。"
            )
        self._p(tier_p, anchor_name="tiers")

        # Figure 2 stacked barh (segments = position 1/2/3/other within each L1)
        seg_names = ["第一位事项", "第二位事项", "第三位事项", "其他事项"]
        seg_series = []
        for sidx in range(4):
            vals = []
            for r in top10:
                if sidx < 3 and len(r["top3_l2"]) > sidx:
                    vals.append(round(r["top3_l2"][sidx]["share_in_l1_pct"], 4))
                else:
                    vals.append(round(r["other_l2_in_l1"]["share_in_l1_pct"], 4))
            seg_series.append({"name": seg_names[sidx], "values": vals, "color": PALETTE[sidx]})
        items_by_label = {
            r["l1_name"]: {
                "l1_id": r["l1_id"],
                "l1_count": r["count"],
                "top3": r["top3_l2"],
                "other": r["other_l2_in_l1"],
            }
            for r in top10
        }
        self._chart(
            "fig2_top_l2_stacked", "stacked_barh", "全国十大诉求领域前三位二级事项构成", "%",
            [r["l1_name"] for r in top10], seg_series,
            "本图各分段占比的分母均为所属一级领域的有效分类留言数（不是全国总留言数），因此每一行四个分段合计约为100%；"
            "各行第一位、第二位、第三位分段对应的具体二级事项名称各不相同，详见下方对应表。",
            extra={
                "items_by_label": items_by_label,
                "series_convention": "series[s].values[j] 为 labels[j] 一级领域中第s个位置段（前三位二级事项或其他事项）的组内占比",
                "row_denominators_l1_count": [r["count"] for r in top10],
            },
            x_label="占所属一级领域有效分类留言比例（%）",
        )
        rows2 = []
        for r in top10:
            t = r["top3_l2"]
            row = {"l1": r["l1_name"]}
            for k, key in enumerate(("first", "second", "third")):
                row[key] = f"{t[k]['l2_name']}（{fmt1(t[k]['share_in_l1_pct'])}%）" if k < len(t) else "—"
            row["other"] = f"{fmt1(r['other_l2_in_l1']['share_in_l1_pct'])}%（{r['other_l2_in_l1']['count']}条）"
            rows2.append(row)
        self._table(
            "十大一级领域前三位二级事项及其他事项占比对照",
            [("l1", "一级领域"), ("first", "第一位（占本领域）"), ("second", "第二位（占本领域）"), ("third", "第三位（占本领域）"), ("other", "其他事项（占本领域）")],
            rows2,
            "分母为各行所属一级领域的有效分类留言数（L1内二级占比，而非占全部留言比例）；各行的前三位二级事项均按未舍入留言数降序排列，其他事项数量等于该领域有效分类留言减去前三位留言数之和。",
        )

        # All 10 L1 subsections
        l1_series_by_id = {s["l1_id"]: s for s in self.trend["l1_series"]}
        for idx, item in enumerate(top10):
            lid = item["l1_id"]
            lname = item["l1_name"]
            t3 = item["top3_l2"]
            oth = item["other_l2_in_l1"]
            h_title = f"{idx + 1}. {lname}：{'、'.join(x['l2_name'] for x in t3[:2])}等受关注"
            self._h3(h_title)

            names3 = "、".join(x["l2_name"] for x in t3) if len(t3) != 2 else f"{t3[0]['l2_name']}和{t3[1]['l2_name']}"
            shs_list = "、".join(f"{fmt1(x['share_in_l1_pct'])}%" for x in t3)
            s_l1 = fmt1(item["share_pct"])
            n_l1 = istr(item["count"])
            rank_l1 = istr(item["rank"])
            sum3 = fmt1(item["top3_l2_share_sum_in_l1_pct"])
            oth_s = fmt1(oth["share_in_l1_pct"])

            # Phrases from top1 and top2 covered L2s
            c_p1, _ = self.cite_phrases_clause(t3[0]["l2_id"], max_phrases=2 if cl < 2 else 1, avoid_used=False) if t3 else ("", [])
            c_p2, _ = self.cite_phrases_clause(t3[1]["l2_id"], max_phrases=1 if cl >= 1 else 2, avoid_used=False) if len(t3) > 1 else ("", [])
            phrase_parts = []
            if c_p1:
                phrase_parts.append(c_p1)
            if c_p2:
                phrase_parts.append(c_p2)
            if phrase_parts:
                phrase_txt = "从具体表述看，" + "；此外，".join(phrase_parts) + "。上述比例均为各L2分层抽样样本内比例，而非全国全量留言发生率。"
            else:
                defs = []
                for x in t3[:2]:
                    dfn = _clean_def(self.l2_meta.get(x["l2_id"], {}).get("definition", ""))
                    if dfn:
                        defs.append(f"{x['l2_name']}口径涵盖{dfn}")
                phrase_txt = (
                    "从正式标签口径看，" + "；".join(defs) + "。由于上述重点二级事项未纳入本轮公开语义抽样归并，本报告不为其推断具体痛点短语，仅依据真实留言数与占比分析。"
                )

            base_p = (
                f"{lname}领域本期占全部有效分类留言的{s_l1}%（{n_l1}条），在{len(self.l1_ids)}个一级领域中位列第{rank_l1}位。"
                f"该领域排名前列的二级事项为{names3}，占本领域留言的比重分别为{shs_list}"
                f"（分母为该一级领域有效分类留言{n_l1}条），前列事项合计占{sum3}%，领域内其他二级事项合计占{oth_s}%。"
            )
            synth_full = (
                f"综合占比与内容线索看，{lname}的诉求重心落在{t3[0]['l2_name']}等具体服务环节，但前三位之外仍有{oth_s}%的细分诉求分布在其余二级事项中，"
                f"提示治理观察既要抓住高频事项，也不能忽视长尾事项；上述结构关系反映平台留言的领域内分布特征，不作因果外推。"
            )
            synth_compact = (
                f"总体看，{lname}内部呈现头部事项相对集中与长尾事项并存的特点（其他事项占{oth_s}%），上述差异为描述性分布特征，不作因果解释。"
            )
            self._p(base_p + phrase_txt + (synth_compact if cl >= 2 else synth_full), anchor_name=f"l1_{idx}")

            # Stash info for optional pool (computed later avoiding used core phrases)
        self._top10_l1_series_map = l1_series_by_id

    def _l2_evidence_or_scope(self, l2_id: str, max_p: int = 2, avoid_used: bool = True) -> str:
        clause, _ = self.cite_phrases_clause(l2_id, max_phrases=max_p, avoid_used=avoid_used)
        if clause:
            return clause
        se = self.sem.get(l2_id)
        lname = self.l2_meta.get(l2_id, {}).get("l2_name", l2_id)
        if se and se.get("covered"):
            return f"该事项公开抽样短语已在对应领域小节列示（样本量n={istr(se['sample_n'])}），此处不重复铺陈短语，重点比较其份额变化"
        dfn = _clean_def(self.l2_meta.get(l2_id, {}).get("definition", ""))
        if dfn:
            return f"{lname}未纳入本轮公开语义抽样、不推断痛点短语，其正式标签口径涵盖{dfn}（本句仅作标签范围说明）"
        return f"{lname}未纳入本轮公开语义抽样，不为其推断具体痛点短语"

    def _build_trends(self, cl: int) -> None:
        tr = self.trend
        years = tr["years"]
        y0, y1 = years[0], years[-1]
        wt = tr["window_type"]
        win_lbl = tr["window_label"]
        denom_list_txt = "、".join(f"{y}年{istr(d)}条" for y, d in zip(years, tr["denominator_by_year"]))

        self._h3("（二）年度趋势对比分析")
        self._note(
            f"长期趋势窗口类型为{win_lbl}，可比年份为{y0}—{y1}年共{len(years)}年；各年占比分母为该年对应窗口的全部有效分类留言。"
            f"未纳入的不完整或早期低覆盖观察年份共{len(tr['excluded_years'])}个，剔除原因详见本节末与数据说明；固定连续城市对照组含{tr['fixed_cohort']['cohort_city_count']}个城市。"
        )

        # Figure 3: top5 L1 background trend
        top5 = tr["top5_l1_series"]
        self._chart(
            "fig3_l1_annual_trend", "line",
            f"{y0}—{y1}年全国前五位一级领域{'同期' if wt != 'ALL' else ''}占比变化（{win_lbl}）",
            "%",
            [str(y) for y in years],
            [
                {
                    "name": s["l1_name"],
                    "values": [round(v, 4) for v in s["values_pct"]],
                    "l1_id": s["l1_id"],
                    "l1_id_or_l1_id": s["l1_id"],
                    "color": PALETTE[i],
                }
                for i, s in enumerate(top5)
            ],
            f"分母为各年同一比较窗口（{win_lbl}）的全部有效分类留言，不是固定城市分母；本图选取本期排名前5位的一级领域作背景序列，前10位完整背景序列已存于事实包。"
            f"各年城市覆盖不同，趋势解读须结合固定城市对照。",
            extra={
                "years": [int(y) for y in years],
                "window_type": wt,
                "denominator_by_year": tr["denominator_by_year"],
                "l1_ids": [s["l1_id"] for s in top5],
                "top10_background_series_count": len(tr["l1_series"]),
                "coverage_note_short": "城市覆盖逐年变化，详见coverage_by_year",
            },
            x_label="年份（同一窗口口径）" if wt == "ALL" else f"年份（各年{win_lbl}）",
        )
        cols3 = [("year", "年份")] + [(f"c_{s['l1_id']}", s["l1_name"]) for s in top5]
        rows3 = []
        for j, y in enumerate(years):
            r = {"year": f"{y}年"}
            for s in top5:
                r[f"c_{s['l1_id']}"] = pct1(s["values_pct"][j])
            rows3.append(r)
        self._table(
            f"全国前五位一级领域历年{'同期' if wt != 'ALL' else ''}占比（%）",
            cols3, rows3,
            f"分母为各年对应窗口全部有效分类留言，各年分母依次为：{denom_list_txt}；图3仅列示前5位背景领域，事实包同时保留本期前10位一级领域背景序列。",
        )

        # Dynamic L1 background summary
        chg_strs = [f"{s['l1_name']}由{fmt1(s['values_pct'][0])}%变为{fmt1(s['values_pct'][-1])}%（{fmt1(s['change_pp'])}个百分点）" for s in top5]
        small_chg = [s for s in top5 if abs(s["change_pp"]) < 1.0]
        big_chg = [s for s in top5 if abs(s["change_pp"]) >= 2.0]
        rest5 = tr["l1_series"][5:10]
        rest_names = "、".join(s["l1_name"] for s in rest5)
        l1_bg_p = (
            f"以一级领域作为长期背景观察，{y0}年至{y1}年各主要领域的份额变化并不整齐划一：{ '；'.join(chg_strs) }"
            f"（百分点差值由期初、期末占比计算）。其中，首尾变动绝对值小于1个百分点的领域有{len(small_chg)}个"
            f"{ '（' + '、'.join(s['l1_name'] for s in small_chg) + '）' if small_chg else '' }，"
            f"首尾变动绝对值达到或超过2个百分点的领域有{len(big_chg)}个"
            f"{ '（' + '、'.join(s['l1_name'] for s in big_chg) + '）' if big_chg else '' }。"
            f"排名第6至第10位的背景领域{rest_names}同样纳入事实包跟踪，一级层面的整体位次变化幅度总体小于部分二级具体事项的内部调整。"
        )
        self._p(l1_bg_p, anchor_name="trend_l1_bg")

        # Figure 4: current period overall top3 L2 trend
        top3 = tr["top3_l2_series"]
        self._chart(
            "fig4_top3_l2_trend", "line",
            f"本期全国排名前三的二级事项历年{'同期' if wt != 'ALL' else ''}占比变化（{y0}—{y1}年）",
            "%",
            [str(y) for y in years],
            [
                {
                    "name": s["name"],
                    "values": [round(v, 4) for v in s["values_pct"]],
                    "l2_id": s["l2_id"],
                    "l1_id": s["l1_id"],
                    "color": PALETTE[i],
                }
                for i, s in enumerate(top3)
            ],
            f"二级事项占比的分母为同期（{win_lbl}）全部有效分类留言，而非所属一级领域留言数；"
            f"图中主线为全样本口径，下方固定连续城市对照组附表同步列出对照组（{tr['fixed_cohort']['cohort_city_count']}城）各年占比，对照组分母为对照组内同期有效分类留言数。",
            extra={
                "years": [int(y) for y in years],
                "window_type": wt,
                "denominator_by_year": tr["denominator_by_year"],
                "fixed_cohort_values_pct": {s["l2_id"]: s["cohort_values_pct"] for s in top3},
                "fixed_cohort_values_by_name": {s["name"]: s["cohort_values_pct"] for s in top3},
                "fixed_cohort_series": [{"name": s["name"], "l2_id": s["l2_id"], "values": s["cohort_values_pct"]} for s in top3],
                "cohort_denominator_by_year": tr["cohort_denominator_by_year"],
                "cohort_city_count": tr["fixed_cohort"]["cohort_city_count"],
                "l2_ids": [s["l2_id"] for s in top3],
            },
            x_label="年份（同期同窗口）",
        )
        cols4 = [("year", "年份")] + [(f"l2_{s['l2_id']}", s["name"]) for s in top3]
        rows4, rows4c = [], []
        for j, y in enumerate(years):
            r, rc = {"year": f"{y}年"}, {"year": f"{y}年"}
            for s in top3:
                r[f"l2_{s['l2_id']}"] = pct1(s["values_pct"][j])
                rc[f"l2_{s['l2_id']}"] = pct1(s["cohort_values_pct"][j])
            rows4.append(r)
            rows4c.append(rc)
        self._table(
            f"本期全国前三位二级事项历年{'同期' if wt != 'ALL' else ''}全样本占比",
            cols4, rows4,
            f"分母为各年同窗口全部有效分类留言，具体各年分母为：{denom_list_txt}。",
        )
        self._table(
            f"固定连续城市对照组中本期前三位二级事项历年{'同期' if wt != 'ALL' else ''}占比",
            cols4, rows4c,
            f"分母为固定连续城市对照组（{tr['fixed_cohort']['cohort_city_count']}个城市）在各年同窗口内的有效分类留言数，各年对照组分母为："
            + "、".join(f"{y}年{istr(d)}条" for y, d in zip(years, tr["cohort_denominator_by_year"]))
            + "；该分母与全样本分母不同，占比用于同组跨期比较。",
        )

        # Subsection 1: top3 L2 trajectories
        self._h3("1. 本期前三位二级事项的长期轨迹与固定组对照")
        l1_series_map = {s["l1_id"]: s for s in tr["l1_series"]}
        for k, s in enumerate(top3[:3]):
            vals = s["values_pct"]
            cvals = s["cohort_values_pct"]
            max_v, min_v = max(vals), min(vals)
            max_y, min_y = _argmax_year(vals, years), _argmin_year(vals, years)
            chg = s["change_pp"]
            shape = describe_series_shape(vals)
            coh_chg = round(cvals[-1] - cvals[0], 4)

            def _sgn(x: float) -> int:
                return 1 if x > 0 else (-1 if x < 0 else 0)

            same_dir_txt = (
                "方向一致" if _sgn(chg) == _sgn(coh_chg) and _sgn(chg) != 0
                else ("两者均基本持平" if _sgn(chg) == 0 and _sgn(coh_chg) == 0 else "方向存在差异")
            )
            cov_txt = ""
            if "2019" in years:
                i19 = years.index("2019")
                mid_parts = [f"{yy}年{fmt1(vals[years.index(yy)])}%" for yy in ("2020", "2021", "2022") if yy in years]
                if mid_parts:
                    cov_txt = (
                        f"分阶段数值对照看，2019年该项占比为{fmt1(vals[i19])}%，2020—2022年属于可比窗口的年份数值为{'、'.join(mid_parts)}；"
                        f"此处仅陈述实测占比差异，不预设特定事件因果。"
                    )
            ev_clause = self._l2_evidence_or_scope(s["l2_id"], max_p=2 if cl == 0 else 1, avoid_used=True)
            mag_cmp = "大于" if abs(coh_chg) >= abs(chg) else "小于"
            p_tr = (
                f"{s['name']}（隶属{s['l1_name']}，本期占全部有效分类留言{fmt1(self.ov['top_l2_overall'][k]['share_overall_pct'])}%）在{y0}—{y1}年{win_lbl}窗口中，"
                f"占比由{fmt1(vals[0])}%变为{fmt1(vals[-1])}%，首尾变动{fmt1(chg)}个百分点，整体{shape}；"
                f"窗口内最高值出现在{max_y}年（{fmt1(max_v)}%），最低值出现在{min_y}年（{fmt1(min_v)}%）。{cov_txt}"
                f"在{tr['fixed_cohort']['cohort_city_count']}个固定连续城市组成的对照组中，该项占比由{fmt1(cvals[0])}%变为{fmt1(cvals[-1])}%（变动{fmt1(coh_chg)}个百分点），"
                f"全样本首尾变动幅度{mag_cmp}固定组变动幅度，两者变化方向{same_dir_txt}。"
                f"{ev_clause}。"
            )
            self._p(p_tr, anchor_name=f"trend_l2_{k}")

        # Subsection 2: internal L1 L2 shifts (top 4 L1 in core; 5-10 in optional pool)
        shifts = tr["internal_l1_shifts"]
        self._h3("2. 主要一级领域内部的二级事项更替")
        core_shift_l1s = [s["l1_name"] for s in shifts[:4]]
        self._p(
            f"一级领域占比的相对稳定可能掩盖内部具体事项的明显消长。本小节选取本期排名前4位的一级领域（{'、'.join(core_shift_l1s)}），"
            f"在{y0}年与{y1}年同窗口之间比较其内部二级事项份额变化。为避免极小基数造成虚假的大幅波动，统一采用基期筛选规则："
            f"仅比较基期（{y0}年对应窗口）占全国全部有效分类留言比重不低于0.5%的二级事项（筛选后各领域的纳入事项数见下文），"
            f"占比分母均为当年同窗口全部有效分类留言。",
            anchor_name="shift_intro",
        )
        for si, sh in enumerate(shifts[:4]):
            inc, dec = sh.get("largest_increase"), sh.get("largest_decrease")
            if not inc or not dec:
                self._p(f"{sh['l1_name']}在该基期筛选规则下可比较的二级事项不足，本节不对其内部消长作定量结论。", anchor_name=f"shift_{si}")
                continue
            l1s = l1_series_map.get(sh["l1_id"])
            l1_chg = l1s["change_pp"] if l1s else 0.0
            inc_chg, dec_chg = inc["change_pp"], dec["change_pp"]
            exceed_txt = "大于" if abs(inc_chg) > abs(l1_chg) else "不大于"
            ev_inc = self._l2_evidence_or_scope(inc["l2_id"], max_p=1, avoid_used=True)
            dec_tail = ""
            if cl < 2:
                ev_dec = self._l2_evidence_or_scope(dec["l2_id"], max_p=1, avoid_used=True)
                dec_tail = f"对于份额回落的{dec['l2_name']}，{ev_dec}。"
            p_sh = (
                f"{sh['l1_name']}领域内部，纳入本次筛选比较的二级事项有{sh['eligible_child_l2_n']}个（该领域共有{sh['total_child_l2_n']}个正式二级事项）。"
                f"{y0}年至{y1}年间，占比提升最多的是{inc['l2_name']}，由{fmt1(inc['start_share_pct'])}%升至{fmt1(inc['end_share_pct'])}%"
                f"（上升{fmt1(inc_chg)}个百分点，窗口内留言数由{istr(inc['start_count'])}条变为{istr(inc['end_count'])}条）；"
                f"占比下降最多的是{dec['l2_name']}，由{fmt1(dec['start_share_pct'])}%变为{fmt1(dec['end_share_pct'])}%"
                f"（变动{fmt1(dec_chg)}个百分点）。同期{sh['l1_name']}整体占比首尾变动{fmt1(l1_chg)}个百分点，"
                f"内部最大升幅事项的变动幅度{exceed_txt}一级领域整体变动幅度，显示一级层面汇总数字背后存在具体事项重排。"
                f"{ev_inc}。{dec_tail}"
            )
            self._p(p_sh, anchor_name=f"shift_{si}")

        # Subsection 3: coverage and comparability
        self._h3("3. 跨期覆盖变化与可比性边界")
        cov = tr["coverage_by_year"]
        ys_show = [years[0], years[len(years) // 2], years[-1]]
        # Preserve order and uniqueness
        ys_show = list(dict.fromkeys(ys_show))
        cov_segs = []
        for y in ys_show:
            c = cov[y]
            cov_segs.append(
                f"{y}年有留言城市{istr(c['cities_with_data'])}个、具备窗口全部季度索引记录城市{istr(c['cities_with_all_quarters_in_window'])}个、"
                f"有效分类分母{istr(c['total_classified'])}条"
            )
        excl = tr["excluded_years"]
        excl_examples = "；".join(f"{e['year']}年：{e['reason']}" for e in excl[:3]) if excl else "无"
        coh = tr["fixed_cohort"]
        p_cov = (
            f"长期趋势的首要干扰来自样本覆盖面的扩张。按窗口季度索引统计，{'；'.join(cov_segs)}，"
            f"可见有留言城市数与窗口完整季度城市数均随时间明显增长，全样本占比的起止差异因此同时包含覆盖扩展与真实结构变化。"
            f"为此，本报告另设固定连续城市对照组，共{coh['cohort_city_count']}个城市（入选条件为：{coh['definition']}），"
            f"并在趋势各年统一使用这组城市作为对照分母来源。被排除在趋势窗口之外的观察年份共{len(excl)}个，典型原因例如：{excl_examples}。"
            f"{PLATFORM_SOURCE_CAVEAT}。固定组内各平台自身的留言活跃度仍会随时间变化，故固定组对照也不是完全外生的纯净面板，结论应保持审慎。"
        )
        self._p(p_cov, anchor_name="coverage")
        self._note(
            "跨期比较提示：" + "；".join(tr["coverage_warnings"]) + f"（趋势各年占比分母为对应窗口全部有效分类留言，对照组分母见上表注。）"
        )

    def _build_six_dims(self, cl: int) -> None:
        master_total = self.six["master_cities_total"]
        scope_total = self.six["total_classified"]
        master_ver = str(self.fp.get("city_master_version", ""))

        self._h2("二、居民政策诉求结构性分析")
        self._p(
            f"本部分基于统一版本的城市属性底表（{master_ver}，底表城市数{master_total}个）将城市分别划入六个维度分组，"
            f"比较各组内居民政策诉求的占比结构。分析以组内合并留言占比为主口径，即某一级领域在某组内的占比，"
            f"分母为该组内本期有效分类留言总数；同时给出城市等权平均占比作为参考，即先算每个城市内部的一级领域占比，"
            f"再对组内本期有留言城市取简单算术平均。凡缺失相应维度属性的城市一律从该维度分组中剔除，不插补、不以省均值代填；"
            f"各维度有效属性城市所贡献的留言量占比并不相同，跨组差异为描述性统计关系，不作因果解释。"
        )
        self._note(
            f"结构性分析统一分母规则：组内合并占比的分母为各组内有效分类留言（一级领域计数之和）；"
            f"各组占全部有效留言比例的分母为本期全部有效分类留言{istr(scope_total)}条。"
            f"由于缺失属性城市被剔除，各组占全部有效留言比例之和等于该维度留言覆盖率而非必然100%。"
        )
        _gc_meta = (self.fp.get("grouping_rules") or {}).get("group_consistency_with_shared_rules") or {}
        _gc_mis = sum(int(v.get("mismatched_cities", 0)) for v in _gc_meta.values()) if isinstance(_gc_meta, dict) else 0
        _top_grp_bits = []
        for _d in self.dims:
            _gs = sorted(_d["groups"], key=lambda g: (-float(g.get("share_of_scope_classified_pct") or 0.0), str(g.get("group"))))
            if _gs:
                _g0 = _gs[0]
                _top_grp_bits.append(f"{_d['label']}中{_g0['group']}占该期有效留言{fmt1(_g0['share_of_scope_classified_pct'])}%（{_g0['cities']}城）")
        self._note(
            f"城市分组统计与平台集中度提示：各组城市数、缺失剔除城市数与指标年份分布已在上方各维度表中逐项列明，"
            f"底表分组标签与共享分组规则脚本逐城核对的不一致城市数合计为{istr(_gc_mis)}个。六维中留言集中度最高的分组依次为："
            + "；".join(_top_grp_bits) +
            "。上述集中度反映历史平台收录渠道与城市接入结构形成的样本构成，不代表各类型城市在全国人口、行政单位或现实治理工作量中的实际权重；"
            "人口结构维度有效城市覆盖偏低时，仅作该有效子样本的描述性参考。"
        )

        top8_l1 = self.ov["all_l1"][:8]
        top6_l1 = self.ov["all_l1"][:6]

        for d in self.dims:
            dkey = d["key"]
            dlabel = d["label"]
            groups = d["groups"]
            self._h3(DIM_SECTION_TITLES[dkey])

            ydist = d["year_distribution"]
            ydist_txt = "、".join(f"{k}年{v}城" for k, v in ydist.items()) if ydist else "不适用（行政区划固定归属，无年度指标）"
            basis_txt = ""
            if dkey == "economic":
                bc = d.get("gdp_basis_city_counts") or {}
                basis_txt = (
                    f" 人均GDP来源口径城市数：官方直接公布{int(bc.get('official_published', 0))}城、"
                    f"同年官方GDP与常住人口推算{int(bc.get('derived_same_year_official', 0))}城、"
                    f"未标注来源{int(bc.get('未标注', 0))}城；不同来源分别披露、不作混同解释。"
                )

            self._table(
                f"{dlabel}维度指标定义、分类标准与样本范围",
                [("item", "项目"), ("content", "内容")],
                [
                    {"item": "指标定义", "content": d["definition"]},
                    {"item": "计算方法", "content": d["formula"]},
                    {"item": "分类标准（含本期切点）", "content": d["classification_text"]},
                    {
                        "item": "样本范围与缺失剔除",
                        "content": (
                            f"底表共{master_total}城；本维度有效属性城市{istr(d['sample_cities'])}个（占{fmt1(d['sample_share_of_cities_pct'])}%），"
                            f"缺失剔除{istr(d['missing_cities'])}个（占{fmt1(d['missing_share_of_cities_pct'])}%）；"
                            f"有效属性城市中本期有有效分类留言的城市为{istr(d['attribute_valid_cities_with_scope_messages'])}个。"
                        ),
                    },
                    {
                        "item": "统计分母与留言覆盖",
                        "content": (
                            f"组内合并占比分母为各组内有效分类留言数；占本期全部留言比分母为{istr(scope_total)}条；"
                            f"具有本维度属性的城市留言合计{istr(d['message_coverage_classified_rows'])}条，"
                            f"占本期全部有效分类留言的{fmt1(d['message_coverage_share_pct'])}%（分子除以上述分母{istr(d['message_coverage_denominator_rows'])}条）。"
                        ),
                    },
                    {"item": "指标年份分布", "content": f"{ydist_txt}。{d['year_note']}{basis_txt}"},
                    {"item": "数据来源与口径", "content": d["source_note"]},
                ],
                f"本表占比指标的分母已分别注明：组内合并占比分母为各组有效分类留言，占本期全部留言比分母为本期全部有效分类留言{istr(scope_total)}条；缺失城市不参与分组分母。",
            )
            self._note(
                f"{dlabel}口径补充：并列值规则为{d['tie_rule']}。{d['caliber_notes'][0] if d['caliber_notes'] else ''}"
                f"{d['caliber_notes'][1] if len(d['caliber_notes']) > 1 else ''}分类标准与切点数值详见上方指标分类标准表。"
            )

            # Heatmap (top 8 L1 columns, full 18 L1 referenced in extra & factpack)
            hm_series = []
            for i, l1r in enumerate(top8_l1):
                lid = l1r["l1_id"]
                hm_series.append({
                    "name": l1r["l1_name"],
                    "l1_id": lid,
                    "l1_id_or_l1_id": lid,
                    "values": [round(float(g["l1_shares_pooled_dict"].get(lid, 0.0)), 2) for g in groups],
                    "color": PALETTE[i % len(PALETTE)],
                })
            hm_matrix = [[hm_series[i]["values"][j] for i in range(len(hm_series))] for j in range(len(groups))]
            eq_matrix = [
                [round(float(g["l1_shares_city_equal_dict"].get(l1r["l1_id"], 0.0)), 2) for l1r in top8_l1]
                for g in groups
            ]
            self._chart(
                HEATMAP_IDS[dkey], "heatmap", f"不同{dlabel}城市主要诉求领域组内占比热力图（前8位一级领域）",
                "%", [g["group"] for g in groups], hm_series,
                f"分母为各组（行）组内有效分类留言数（见下方表格），每个单元格为该组内对应一级领域的pooled占比（%）；"
                f"列展示本期全国前8位一级领域而非全部18个领域，故横向相加小于100%（全部18个一级领域均已完整保留于附表与事实包）；"
                f"热力图每行对应一个{dlabel}分组、每列对应一个一级领域。",
                extra={
                    "matrix_convention": "rows=labels, cols=series, cell[j][i]=series[i].values[j]",
                    "matrix": hm_matrix,
                    "city_equal_matrix": eq_matrix,
                    "l1_ids": [l1r["l1_id"] for l1r in top8_l1],
                    "full_l1_ids": list(d["l1_ids"]),
                    "full_l1_names": list(d["l1_names"]),
                    "row_denominators_topic_ok": [g["topic_ok_rows"] for g in groups],
                    "row_group_l1_count_sum": [g["group_l1_count_sum"] for g in groups],
                    "row_cities": [g["cities"] for g in groups],
                    "cutpoints": d["cutpoints"],
                },
                x_label=f"{dlabel}分组（行）× 一级领域（列）",
            )

            # Group key L1 shares table
            tcols = [("group", dlabel + "分组"), ("cities", "城市数"), ("ok", "组内有效留言（条）"), ("scope_sh", "占本期全部有效留言")]
            for l1r in top6_l1:
                tcols.append((f"s_{l1r['l1_id']}", l1r["l1_name"]))
            trows = []
            for g in groups:
                r = {
                    "group": g["group"],
                    "cities": str(g["cities"]),
                    "ok": str(g["topic_ok_rows"]),
                    "scope_sh": pct1(g["share_of_scope_classified_pct"]),
                }
                for l1r in top6_l1:
                    r[f"s_{l1r['l1_id']}"] = pct1(g["l1_shares_pooled_dict"].get(l1r["l1_id"], 0.0))
                trows.append(r)
            self._table(
                f"不同{dlabel}城市主要一级领域组内占比对照（前6位领域）",
                tcols, trows,
                f"各一级领域列分母为该组（行）组内有效分类留言数（“组内有效留言”列，等于该组18个一级领域计数之和），"
                f"“占本期全部有效留言”列分母为本期全部有效分类留言{istr(scope_total)}条；未纳入本表的其余12个一级领域在各组内仍存在，故前6列相加小于100%。",
            )

            # Core analysis paragraphs for this dimension
            spread_sorted = sorted(d["spread_by_l1"], key=lambda s: (-s["spread_pp"], s["l1_id"]))
            top_sp = spread_sorted[:3] if len(spread_sorted) >= 3 else spread_sorted
            g_big = max(groups, key=lambda g: (g["topic_ok_rows"], -len(g["group"])))
            g_small = min(groups, key=lambda g: (g["topic_ok_rows"], len(g["group"])))
            grp_scale_txt = "；".join(
                f"{g['group']}{g['cities']}城、{istr(g['topic_ok_rows'])}条（占本期全部留言{fmt1(g['share_of_scope_classified_pct'])}%）"
                for g in groups
            )
            sp_txt_parts = [
                f"{s['l1_name']}以{s['max_group']}组最高（{fmt1(s['max_share_pct'])}%）、{s['min_group']}组最低（{fmt1(s['min_share_pct'])}%），相差{fmt1(s['spread_pp'])}个百分点"
                for s in (top_sp[:3] if cl < 2 else top_sp[:2])
            ]
            rel_balance = (
                "接近该维度有效城市占比" if abs(d["message_coverage_share_pct"] - d["sample_share_of_cities_pct"]) < 5.0
                else ("明显高于有效城市数量占比" if d["message_coverage_share_pct"] > d["sample_share_of_cities_pct"] else "明显低于有效城市数量占比")
            )
            p_a = (
                f"{dlabel}维度的有效分组城市为{istr(d['sample_cities'])}个（占{master_total}个底表城市的{fmt1(d['sample_share_of_cities_pct'])}%），"
                f"因属性缺失被剔除的城市为{istr(d['missing_cities'])}个（占{fmt1(d['missing_share_of_cities_pct'])}%，不插补）。"
                f"具有该维度属性的城市合计贡献本期{fmt1(d['message_coverage_share_pct'])}%的有效分类留言"
                f"（{istr(d['message_coverage_classified_rows'])}条除以本期分母{istr(d['message_coverage_denominator_rows'])}条），这一留言覆盖份额{rel_balance}，"
                f"提示各维度有效城市并非随机子样本。分组规模上，{grp_scale_txt}。"
                f"在全部18个一级领域中，组间占比极差居前的领域表现为：{'；'.join(sp_txt_parts)}"
                f"（上述组间占比分母均为各组自身有效分类留言数）。"
            )
            if cl == 0:
                s3 = spread_sorted[3] if len(spread_sorted) > 3 else None
                if s3:
                    p_a += f"此外，{s3['l1_name']}在{s3['max_group']}组为{fmt1(s3['max_share_pct'])}%、{s3['min_group']}组为{fmt1(s3['min_share_pct'])}%，同样呈现跨组差异。"
            self._p(p_a, anchor_name=f"dim_{dkey}_a")

            # P2: specific L2 items across largest & smallest message groups + major L1 leader + phrases
            big_l2s = g_big["top_l2"][:2]
            small_l2s = g_small["top_l2"][:2]

            def _fmt_top_l2_list(items: list[dict]) -> str:
                return "、".join(
                    f"{it['l2_name']}（属{it.get('l1_name', self.l2_meta.get(it['l2_id'], {}).get('l1_name', ''))}，占本组{fmt1(it['share_in_group_pct'])}%、{istr(it['count'])}条）"
                    for it in items
                ) or "暂无足够数量事项"

            major_l1_top1 = self.ov["all_l1"][0]
            mlid = major_l1_top1["l1_id"]

            def _leader_in_group(g: dict) -> dict | None:
                cands = [x for x in g.get("top_l2_by_major_l1", []) if x["major_l1_id"] == mlid]
                cands.sort(key=lambda x: x["rank_in_l1_in_group"])
                return cands[0] if cands else None

            lb_big, lb_small = _leader_in_group(g_big), _leader_in_group(g_small)
            leader_txt = ""
            if lb_big and lb_small:
                leader_txt = (
                    f"在{major_l1_top1['l1_name']}这一最大领域内，{g_big['group']}组居首的二级事项为{lb_big['l2_name']}"
                    f"（占本组留言{fmt1(lb_big['share_in_group_pct'])}%、占本组该领域留言{fmt1(lb_big['share_in_l1_in_group_pct'])}%），"
                    f"{g_small['group']}组居首的则为{lb_small['l2_name']}"
                    f"（占本组{fmt1(lb_small['share_in_group_pct'])}%、占本组该领域{fmt1(lb_small['share_in_l1_in_group_pct'])}%），"
                    f"说明同一一级领域内部的具体问题构成也随{dlabel}而不同。"
                )

            sem_l2_picked = None
            for gsrc in (g_big, g_small):
                for it in gsrc["top_l2"][:4]:
                    se = self.sem.get(it["l2_id"])
                    if se and se.get("covered"):
                        sem_l2_picked = it
                        break
                if sem_l2_picked:
                    break
            sem_txt = ""
            if sem_l2_picked:
                cl_txt, _ = self.cite_phrases_clause(sem_l2_picked["l2_id"], max_phrases=2 if cl == 0 else 1, avoid_used=True)
                if cl_txt:
                    sem_txt = f"语义抽样提供了上述高频事项的观察切口：{cl_txt}（该抽样比例仅用于理解事项内涵，不外推为本组或全国总体比例）。"
            if not sem_txt:
                sem_txt = "对未纳入本轮公开语义抽样的二级事项，本报告仅引用其真实名称、数量与占比，不补写具体痛点短语。"

            p_b = (
                f"落到二级具体事项（分母为各组内有效分类留言数），组内有效留言最多的{g_big['group']}组排名靠前的二级事项为{_fmt_top_l2_list(big_l2s)}；"
                f"而组内有效留言相对较少的{g_small['group']}组排名靠前的二级事项为{_fmt_top_l2_list(small_l2s)}。"
                f"{leader_txt}{sem_txt}"
            )
            if cl < 2:
                # Also contrast another pair of groups' top L2 (group with smallest share_of_scope vs max spread group)
                other_g = groups[-1] if len(groups) > 1 else groups[0]
                og_l2 = other_g["top_l2"][0] if other_g["top_l2"] else None
                bg_l2 = g_big["top_l2"][0] if g_big["top_l2"] else None
                if og_l2 and bg_l2:
                    p_b += (
                        f"进一步对照，{g_big['group']}组的第一大二级事项{bg_l2['l2_name']}占本组{fmt1(bg_l2['share_in_group_pct'])}%，"
                        f"{other_g['group']}组的第一大二级事项{og_l2['l2_name']}占本组{fmt1(og_l2['share_in_group_pct'])}%，"
                        f"两组的首位事项是否相同为{'是' if og_l2['l2_id'] == bg_l2['l2_id'] else '否'}，"
                        f"反映不同{dlabel}城市的高频民生触点存在结构性差别。"
                    )
            self._p(p_b, anchor_name=f"dim_{dkey}_b")

            # P3: pooled vs city-equal contrast + low coverage boundary + non-causal synthesis
            best_w = None
            for g in groups:
                for l1r in top8_l1:
                    lid = l1r["l1_id"]
                    pv = float(g["l1_shares_pooled_dict"].get(lid, 0.0))
                    ev = float(g["l1_shares_city_equal_dict"].get(lid, 0.0))
                    dpp = pp_diff(pv, ev)
                    key = (-abs(dpp), lid, g["group"])
                    if best_w is None or key < best_w[0]:
                        best_w = (key, g, l1r, pv, ev, dpp)
            w_txt = ""
            if best_w is not None:
                _, wg, wl1, pv, ev, dpp = best_w
                w_txt = (
                    f"权重口径对照方面，在{wg['group']}组的{wl1['l1_name']}上，按留言量合并的组内合并占比为{fmt1(pv)}%，"
                    f"而组内{wg['cities_in_equal_weight_n']}个本期有留言城市的城市等权简单平均占比为{fmt1(ev)}%，两者相差{fmt1(abs(dpp))}个百分点；"
                    f"该组属性有效城市共{wg['cities']}个，其中{wg['cities_in_equal_weight_n']}个城市本期有留言进入等权平均。"
                    f"pooled受高留言量城市拉动，城市等权突出城市个体的普遍水平且非人口加权，两者并列有助于识别头部城市对组内均值的拉动方向。"
                )
            low_cov_txt = ""
            if dkey == "population" or d["sample_share_of_cities_pct"] < 50.0:
                low_cov_txt = (
                    f"必须特别强调本维度样本范围的局限性：{dlabel}仅有{istr(d['sample_cities'])}个城市具备有效分组属性，"
                    f"高达{istr(d['missing_cities'])}个城市（占全部{master_total}城的{fmt1(d['missing_share_of_cities_pct'])}%）因配对人口等指标缺失被排除，"
                    f"虽然这{istr(d['sample_cities'])}个有效城市覆盖了本期{fmt1(d['message_coverage_share_pct'])}%的留言，"
                    f"但它们在城市规模和平台活跃度上明显偏向特定类型，因此本维度结论严格限定于这{istr(d['sample_cities'])}个样本城市，"
                    f"绝不能外推至全部{master_total}个城市，更不能代表全国所有城市居民的人口结构特征。"
                )
            s0 = spread_sorted[0] if spread_sorted else None
            noncausal = (
                f"从审慎解释看，上述分布显示{dlabel}与平台收录诉求的领域构成存在值得关注的对应关系（如{s0['l1_name'] if s0 else '头部领域'}在{s0['max_group'] if s0 else '部分'}组与{s0['min_group'] if s0 else '其他'}组之间的差异），"
                f"但属性指标年份与留言时期并不完全同步，且不同城市平台渗透率和表达习惯不同，"
                f"故组间差异不能解释为{dlabel}对居民诉求的因果效应，也不代表统计显著性检验意义上的差异结论。"
            )
            self._p(w_txt + low_cov_txt + noncausal, anchor_name=f"dim_{dkey}_c")

            if dkey == "industry":
                self._build_resource_comparison(cl)

        self._build_synthesis(cl)

    def _build_resource_comparison(self, cl: int) -> None:
        rc = self.rc
        rg, ng = rc["resource_group"], rc["non_resource_group"]
        focus = rc["focus_l1"][:5]
        labels = [f["l1_name"] for f in focus]
        self._chart(
            "fig9_resource_comparison", "grouped_bar", "资源型与非资源型城市主要差异领域占比对比（按组间差绝对值选取）",
            "%", labels,
            [
                {"name": rg["short_label"], "values": [round(float(rg["l1_shares_pooled_dict"].get(f["l1_id"], 0.0)), 4) for f in focus], "color": "#b85c5c"},
                {"name": ng["short_label"], "values": [round(float(ng["l1_shares_pooled_dict"].get(f["l1_id"], 0.0)), 4) for f in focus], "color": "#2f5b88"},
            ],
            f"分母分别为资源型组内有效分类留言{istr(rg['topic_ok_rows'])}条（{rg['cities']}个城市）与非资源型组内有效分类留言{istr(ng['topic_ok_rows'])}条（{ng['cities']}个城市），"
            f"两组各自组内占比合计约100%；两组一级领域标签为代表性对比项（按两组占比差绝对值从大到小选取前{len(focus)}个），资源型属性与产业结构三组分类相互重叠。",
            extra={
                "l1_ids": [f["l1_id"] for f in focus],
                "focus_l1_differences": focus,
                "resource_cities": rg["cities"],
                "non_resource_cities": ng["cities"],
                "resource_denominator_topic_ok": rg["topic_ok_rows"],
                "non_resource_denominator_topic_ok": ng["topic_ok_rows"],
            },
            x_label="一级领域（按资源型与非资源型占比差绝对值选取）",
        )
        diff_rows = []
        for d in rc["l1_difference_table"][:10]:
            diff_rows.append({
                "l1": d["l1_name"],
                "rsh": pct1(d["resource_share_pct"]),
                "nsh": pct1(d["non_resource_share_pct"]),
                "diff": f"{float(d['diff_pp_resource_minus_non']):+.1f}",
            })
        self._table(
            "资源型与非资源型城市组内占比差异前十位一级领域",
            [("l1", "一级领域"), ("rsh", "资源型城市组内占比"), ("nsh", "非资源型城市组内占比"), ("diff", "差值（百分点，资源减非资源）")],
            diff_rows,
            f"资源型组内占比分母为资源型城市有效分类留言{istr(rg['topic_ok_rows'])}条，非资源型组内占比分母为非资源型城市有效分类留言{istr(ng['topic_ok_rows'])}条；差值由未舍入组内占比相减得到，仅按差绝对值排序展示前10位。",
        )

        top3d = focus[:3]
        d_segs = [
            f"{d['l1_name']}在资源型组为{fmt1(d['resource_share_pct'])}%、非资源型组为{fmt1(d['non_resource_share_pct'])}%（资源型组较非资源型组{pp_word(d['diff_pp_resource_minus_non'])}）"
            for d in top3d
        ]
        p_r1 = (
            f"产业结构还存在一条独立于三分类的重叠观察线：依据2013年国家资源型城市名录，底表{self.six['master_cities_total']}个城市中，"
            f"列入名单的资源型城市有{rg['cities']}个（贡献本期有效分类留言{istr(rg['topic_ok_rows'])}条，占全部留言{fmt1(rg['share_of_scope_classified_pct'])}%），"
            f"未列入名单的城市有{ng['cities']}个（贡献{istr(ng['topic_ok_rows'])}条，占{fmt1(ng['share_of_scope_classified_pct'])}%）。"
            f"两组对比差异最突出的一级领域包括：{'；'.join(d_segs)}。这些差异说明两类城市平台的诉求议题权重存在系统性差别，"
            f"但由于资源型城市同时分布在生产制造型、服务业主导型和综合型之中，上述差别不能简单归结为单一产业口径。"
        )
        self._p(p_r1, anchor_name="res_comp_a")

        r_l2s = "、".join(f"{x['l2_name']}（{fmt1(x['share_in_group_pct'])}%）" for x in rg["top_l2"][:3])
        n_l2s = "、".join(f"{x['l2_name']}（{fmt1(x['share_in_group_pct'])}%）" for x in ng["top_l2"][:3])
        sem_r_txt = ""
        for x in rg["top_l2"][:3]:
            se = self.sem.get(x["l2_id"])
            if se and se.get("covered"):
                cl_t, _ = self.cite_phrases_clause(x["l2_id"], max_phrases=1, avoid_used=True)
                if cl_t:
                    sem_r_txt = f"以资源型组内前列事项为例，{cl_t}（抽样比例仅作语义参考）。"
                    break
        p_r2 = (
            f"具体二级事项上（分母为各自组内有效分类留言），资源型城市组内居前的二级事项为{r_l2s}，"
            f"未列入名单城市组内居前的则为{n_l2s}，两组高频触点的构成并不重合。"
            f"{sem_r_txt}"
            f"解释这一对照时必须保留三重边界：其一，资源型城市依据2013年政策名录识别，未列入仅表示不在该版名单内，不等于这些城市完全不具有资源型产业或历史遗留负担；"
            f"其二，资源型身份与二产占比分组是重叠关系，不能把两组差异全部归因于资源开采本身；"
            f"其三，上述组内占比分母为两类城市各自的留言总量，留言活跃度高的城市在合并口径中权重更大，故描述性差异不作因果推断。"
        )
        self._p(p_r2, anchor_name="res_comp_b")

    def _build_synthesis(self, cl: int) -> None:
        self._h3("（七）结构性差异综合小结")
        dims_sorted = sorted(self.dims, key=lambda d: (-d["descriptive_spread"], d["key"]))
        top6_ids = list(self.dims[0]["descriptive_spread_l1_ids"]) if self.dims else []
        self._chart(
            "fig12_dimension_spread_grouped", "grouped_bar", "六个城市结构维度的描述性组间差异离散度对比",
            "个百分点",
            [d["label"] for d in self.dims],
            [
                {"name": "前6位一级领域平均组间极差", "values": [round(d["descriptive_spread"], 4) for d in self.dims], "color": "#2f5b88"},
                {"name": "全部18个一级领域平均组间极差", "values": [round(d["descriptive_spread_all18"], 4) for d in self.dims], "color": "#d89b3c"},
            ],
            "本图单位为百分点（组内合并占比最大值减最小值的平均），各组占比的分母为各组内有效分类留言数；"
            "指标衡量的是本数据中的描述性差异幅度，不是统计显著性检验量，也不代表因果效应大小。",
            extra={
                "dimension_keys": [d["key"] for d in self.dims],
                "descriptive_spread_top6": [d["descriptive_spread"] for d in self.dims],
                "descriptive_spread_all18": [d["descriptive_spread_all18"] for d in self.dims],
                "basis_l1_ids_top6": top6_ids,
                "basis_note": "前6位指本期全国排名前6位一级领域",
            },
            x_label="城市结构维度",
        )
        srows = []
        for rank, d in enumerate(dims_sorted, 1):
            s_all = sorted(d["spread_by_l1"], key=lambda s: (-s["spread_pp"], s["l1_id"]))
            s_max = s_all[0] if s_all else None
            srows.append({
                "rank": str(rank),
                "dim": d["label"],
                "cities": f"{d['sample_cities']}/{d['master_cities_total']}",
                "sp6": fmt2(d["descriptive_spread"]),
                "sp18": fmt2(d["descriptive_spread_all18"]),
                "top_sp": f"{s_max['l1_name']}（{s_max['max_group']} {fmt1(s_max['max_share_pct'])}% 对 {s_max['min_group']} {fmt1(s_max['min_share_pct'])}%）" if s_max else "—",
            })
        self._table(
            "六个结构维度描述性组间离散度排序与最大极差领域",
            [("rank", "离散度排序"), ("dim", "维度"), ("cities", "有效城市/底表城市"), ("sp6", "前6位领域平均极差（百分点）"), ("sp18", "18领域平均极差（百分点）"), ("top_sp", "组间极差最大的一级领域及组值")],
            srows,
            "表中“组值”的分母为对应分组组内有效分类留言数（pooled占比），平均极差为各一级领域组间极差的算术平均（单位：百分点）；有效城市数受缺失剔除规则影响。",
        )

        rank_txt = "、".join(f"{d['label']}（{fmt1(d['descriptive_spread'])}个百分点）" for d in dims_sorted)
        p_s1 = (
            f"综合六个维度，本报告不按先验印象指定哪类城市差异最大，而按本期真实计算的平均组间极差排序：{rank_txt}"
            f"（首项指标为前6位一级领域平均极差）。由此可见，在本期样本中，{dims_sorted[0]['label']}与{dims_sorted[1]['label']}维度的组间结构分化幅度相对更大，"
            f"而{dims_sorted[-1]['label']}维度的平均组间分化幅度相对较小；全部18个领域平均极差序列与这一排序的对照详见上表和图12，"
            f"若两种口径排序存在差异，说明少数非头部一级领域的组间波动会影响整体离散度判断，需要同时看头部与全量领域口径。"
        )
        self._p(p_s1, anchor_name="synth_a")

        # Cross-dimensional recurring L1 patterns (computed)
        l1_top3_counts: dict[str, int] = {lid: 0 for lid in self.l1_ids}
        l1_max_groups: dict[str, list[str]] = {lid: [] for lid in self.l1_ids}
        l1_sp_sum: dict[str, float] = {lid: 0.0 for lid in self.l1_ids}
        for d in self.dims:
            s_sorted = sorted(d["spread_by_l1"], key=lambda s: (-s["spread_pp"], s["l1_id"]))
            for s in s_sorted[:3]:
                l1_top3_counts[s["l1_id"]] += 1
                l1_max_groups[s["l1_id"]].append(s["max_group"])
            for s in s_sorted:
                l1_sp_sum[s["l1_id"]] += s["spread_pp"]

        rec = [lid for lid in self.l1_ids if l1_top3_counts[lid] >= 2]
        rec.sort(key=lambda lid: (-l1_top3_counts[lid], -l1_sp_sum[lid], lid))
        if not rec:
            rec = sorted(self.l1_ids, key=lambda lid: (-l1_sp_sum[lid], lid))[:3]
        rec_txt_parts = []
        for lid in rec[:3]:
            mgs = l1_max_groups[lid]
            common_g = sorted(mgs, key=lambda g: (-mgs.count(g), g))[0] if mgs else "部分组别"
            if l1_top3_counts[lid] >= 2:
                rec_txt_parts.append(f"{self.l1_names.get(lid, lid)}进入{istr(l1_top3_counts[lid])}个维度的组间极差前三位（较高占比较常出现在{common_g}等组）")
            else:
                rec_txt_parts.append(f"{self.l1_names.get(lid, lid)}在六个维度的平均组间极差累计值居前（累计{fmt1(l1_sp_sum[lid])}个百分点）")
        pop_d = self.dims_by_key.get("population", {})
        pop_n = pop_d.get("sample_cities", 0)
        master_total = self.six["master_cities_total"]
        p_s2 = (
            f"跨维度重复出现的结构性信号更能提示共性议题：{'；'.join(rec_txt_parts)}，"
            f"说明部分民生领域的组间差异并不局限于单一城市分类标准，而是在规模、经济、收入、产业、人口或区域中的多个切面上重复显现。"
            f"与此同时，资源型与非资源型的独立对照补充了产业三分类之外的观察角度，而人口结构等维度受指标公开程度制约仅有{istr(pop_n)}个有效城市（底表共{master_total}个），"
            f"其组间差异幅度虽在排序中占有一席，但样本代表性边界比高覆盖维度更窄。"
            f"总体而言，城市结构差异分析的价值在于识别平台留言诉求的不同侧重，为分类治理研究提供线索；"
            f"所有组间百分比的分母均为各组有效分类留言，任何跨组比较都不能替代对具体城市、具体二级事项及真实留言语义的进一步核验，更不能作因果归因。"
        )
        self._p(p_s2, anchor_name="synth_b")

    def _identity_facts(self) -> dict[str, Any]:
        """Identity vs statistics-eligible vs UNKNOWN denominator facts (uses precomputed factpack fields or exact fallback)."""
        nc = self.nat_ctx or {}
        cur_elig = int(nc.get("current_identity_rows") or 0)
        dup_rows = int(nc.get("duplicate_ingestion_rows") or 0)
        ident_rows = int(nc.get("identity_rows") or (cur_elig + dup_rows))
        unk_geo = int(nc.get("unknown_geography_rows") or 0)
        nat_tok = int(nc.get("topic_ok_rows") or 0)
        non_tok = int(nc.get("non_topic_ok_eligible_rows") if nc.get("non_topic_ok_eligible_rows") is not None else max(0, cur_elig - nat_tok))

        def _p2(num: float, den: float, pre_key: str) -> float:
            if nc.get(pre_key) is not None:
                return float(nc[pre_key])
            return round(100.0 * num / den, 2) if den > 0 else 0.0

        return {
            "ident_rows": ident_rows, "cur_elig": cur_elig, "dup_rows": dup_rows, "unk_geo": unk_geo,
            "nat_tok": nat_tok, "non_tok": non_tok,
            "elig_pct": _p2(cur_elig, ident_rows, "stats_eligible_share_of_identity_pct"),
            "dup_pct": _p2(dup_rows, ident_rows, "duplicate_share_of_identity_pct"),
            "unk_geo_elig_pct": _p2(unk_geo, cur_elig, "unknown_geo_share_of_current_eligible_pct"),
            "tok_elig_pct": _p2(nat_tok, cur_elig, "topic_ok_share_of_current_eligible_pct"),
            "non_tok_elig_pct": _p2(non_tok, cur_elig, "non_topic_ok_share_of_current_eligible_pct"),
        }

    def _recon_texts(self) -> tuple[str, str]:
        rec = self.den_rec or {}
        f = self._identity_facts()
        total_ok = self.ov["total_classified"]
        idx_ok = rec.get("index_topic_ok_sum", total_ok)
        nat_ok = rec.get("national_overview_topic_ok_rows", idx_ok)
        city_ok = rec.get("city_parquet_topic_ok_sum", idx_ok)
        diff_city_idx = rec.get("difference_city_parquet_minus_index_topic_ok", city_ok - idx_ok)
        diff_nat_city = rec.get("difference_national_minus_city_parquet_topic_ok", nat_ok - city_ok)
        full = (
            f"第二，发布包内部不同统计口径的分母已完成勾稽核对，身份记录数与统计可用数严格分开。全部当前身份记录（含重复入库行）为{istr(f['ident_rows'])}条，"
            f"其中重复入库排除{istr(f['dup_rows'])}条（占全部当前身份记录的{fmt2(f['dup_pct'])}%），剔除后统计可用记录（符合统计纳入规则的记录）为{istr(f['cur_elig'])}条，"
            f"占全部当前身份记录的{fmt2(f['elig_pct'])}%；该统计可用记录数是身份层面的统计基数，不作议题占比分母。"
            f"统计可用记录中，有效分类留言为{istr(f['nat_tok'])}条（占统计可用记录的{fmt2(f['tok_elig_pct'])}%），"
            f"未形成有效主题分类的记录为{istr(f['non_tok'])}条（占统计可用记录的{fmt2(f['non_tok_elig_pct'])}%，即主题分类未知部分，单列保留、不强行归入任一领域）；"
            f"地域归属为未知的统计可用记录为{istr(f['unk_geo'])}条（占统计可用记录的{fmt2(f['unk_geo_elig_pct'])}%，保留于全国口径但按规则不摊入任何已知城市）。"
            f"有效分类留言口径下：全国统计概览合计{istr(nat_ok)}条（含未知地域归属和无有效季度归属记录），城市汇总统计表合计{istr(city_ok)}条，"
            f"城市-季度索引合计与地图一级、二级主题聚合表合计均为{istr(idx_ok)}条，三者逐城市-季度核对一致。"
            f"差额精确分解为：可报告城市但无有效季度索引归属差额{istr(diff_city_idx)}条、未知地域归属城市的有效分类留言差额{istr(diff_nat_city)}条，"
            f"合计差额{istr(nat_ok - idx_ok)}条。为使分子（主题聚合留言数）与分母同范围且18个一级领域占比之和约为100%，"
            f"本报告全国概览、趋势和城市分组统一采用城市-季度索引有效分类留言分母。"
        )
        concise = (
            f"分母与身份口径勾稽：全部当前身份记录{istr(f['ident_rows'])}条含重复入库{istr(f['dup_rows'])}条（占{fmt2(f['dup_pct'])}%），"
            f"剔除后统计可用记录{istr(f['cur_elig'])}条（占全部当前身份记录的{fmt2(f['elig_pct'])}%，非议题占比分母）；"
            f"其中有效分类留言{istr(f['nat_tok'])}条（占统计可用记录的{fmt2(f['tok_elig_pct'])}%），主题分类未知记录{istr(f['non_tok'])}条（占{fmt2(f['non_tok_elig_pct'])}%），"
            f"地域未知记录{istr(f['unk_geo'])}条（占统计可用记录的{fmt2(f['unk_geo_elig_pct'])}%，不摊入城市）。"
            f"全国全量有效分类留言{istr(nat_ok)}条较城市-季度索引{istr(idx_ok)}条多{istr(nat_ok - idx_ok)}条"
            f"（无有效季度归属差额{istr(diff_city_idx)}条、未知地域归属有效留言差额{istr(diff_nat_city)}条），本报告议题占比统一采用同范围的索引口径分母。"
        )
        return full, concise

    def _build_response_and_notes(self, cl: int) -> None:
        resp = self.resp
        hist = resp.get("historical_response_efficiency", {})
        dn = hist.get("duration_nonnegative", {})
        tcov = hist.get("time_coverage", {})
        anom = hist.get("anomalies", {})
        rc_p = self.bp.get("response_completeness", {})

        self._h2("政府回应与数据边界")
        med = dn.get("median_days")
        p75 = dn.get("p75_days")
        p90 = dn.get("p90_days")
        n_dn = dn.get("n")
        w7 = dn.get("within7d_pct")
        if med is not None and p90 is not None and n_dn is not None:
            resp_p1 = (
                f"为完整呈现诉求从表达到平台记录回应的链条，本节引用发布包中确定性的时间字段统计，但严格区分统计口径与分母。"
                f"在“全量正式历史已记录回复时间差”口径下（{hist.get('scope', '单一回复时间字段，不等同行政办结耗时')}），"
                f"时间非负的有效时间差样本量为{istr(n_dn)}条，已记录回复时间差中位数为{fmt2(med)}天、75分位数为{fmt2(p75) if p75 is not None else '—'}天、"
                f"90分位数为{fmt2(p90)}天；在该非负时间差样本内，7天以内完成平台记录回复的比例为{fmt1(w7)}%"
                f"（分母同为上述{istr(n_dn)}条非负时间差样本，缺失回复时间不按0天处理）。"
            )
            if tcov.get("reply_time_coverage_pct") is not None:
                resp_p1 += f"全量历史记录中回复时间字段覆盖率约为{fmt1(tcov['reply_time_coverage_pct'])}%（时间字段覆盖统计口径）。"
            if anom.get("negative_rows_excluded_from_nonnegative") is not None:
                resp_p1 += f"另有{istr(anom['negative_rows_excluded_from_nonnegative'])}条负时间差异常记录不计入非负时长分布，异常时间逻辑本身提示部分回复字段可能存在更新覆盖或录入顺序问题。"
        else:
            resp_p1 = "发布包未提供可用的全量历史回复时间差分位数汇总，本节不对回应耗时作数值推断。"
        self._p(resp_p1, anchor_name="resp_1")

        if rc_p:
            resp_p2 = (
                f"回到本期议题统计范围，{self.period_label}城市-季度索引内的报告消息总数（messages口径）为{istr(rc_p.get('index_messages_rows', 0))}条，"
                f"其中含回复日期的记录为{istr(rc_p.get('reply_date_present_rows', 0))}条，"
                f"占同期索引内报告消息总数的{fmt1(rc_p.get('reply_date_present_share_of_messages_pct', 0.0))}%"
                f"（该比例分母为{istr(rc_p.get('index_messages_rows', 0))}条报告消息，而非{istr(rc_p.get('index_topic_ok_rows', 0))}条有效分类留言，两个分母严格区分）。"
                f"本期有效回复时间差记录为{istr(rc_p.get('valid_reply_interval_rows', 0))}条。发布包城市-季度索引仅提供回复时间计数、不提供区间分位明细，"
                f"因此本报告不虚构本期P90，全国历史中位数与P90仅作为独立的历史背景口径引用。"
                f"{resp.get('response_mode_scope_note', '政府回应方式目前仅有样本研究基础，本报告不列示回应方式占比')}"
                f"上述回应时间差只度量平台记录回复时间与留言发布时间的日历间隔，不能等同于问题已解决或行政办结质量。"
            )
        else:
            resp_p2 = "本期回复时间覆盖汇总不可用，且政府回应方式目前仅有样本研究基础，本报告不虚构本期回应耗时或回应方式占比。"
        self._p(resp_p2, anchor_name="resp_2")

        rw_rates = hist.get("observation_window_reply_rates_pct", {})
        if rw_rates.get("reply_within_30d") is not None:
            self._note(
                f"历史回复比例口径提示：发布包属性统计另列有带右截断观察窗口口径的回复比例字段（如30天内比例字段值为{fmt1(rw_rates['reply_within_30d'])}%），"
                "其分母规则与上述时间非负时长样本的7天内比例不同，正文主文统一采用分母明确的非负时间差样本中位数与P90作参照，避免跨口径混读。"
            )

        self._h2("数据与统计说明")
        total_ok = self.ov["total_classified"]
        denom_l1 = self.ov["denominator_used"]
        p_n1 = (
            f"第一，统计分母体系统一且逐层明确。一级领域占比（图1、图3）的分母为对应时期全部有效分类留言，"
            f"本期分母为{istr(denom_l1)}条；一级领域内部二级事项占比（图2分段、十大领域小节）的分母为所属一级领域的有效分类留言数，"
            f"例如本期第一位领域{self.ov['top10_l1'][0]['l1_name']}的领域内分母为其自身有效分类留言{istr(self.ov['top10_l1'][0]['count'])}条；图4及长期趋势中二级事项的占比分母为同期全部有效分类留言，"
            f"不随所属一级领域规模变化；城市分组分析中组内合并占比的分母为各组内有效分类留言数，而各组“占本期全部留言”比例的分母为本期全部有效分类留言{istr(total_ok)}条。"
            f"正文百分比和百分点差值均由未舍入数值计算后四舍五入保留一位小数，因此个别分项直接用显示值相减可能有0.1个百分点尾差。"
        )
        self._p(p_n1, anchor_name="note_den")

        p_n2 = self._recon_texts()[0]
        self._p(p_n2, anchor_name="note_recon")

        dim_cov_bits = "、".join(f"{d['label']}{d['sample_cities']}城（留言覆盖{fmt1(d['message_coverage_share_pct'])}%）" for d in self.dims)
        master_total = self.six["master_cities_total"]
        p_n3 = (
            f"第三，城市属性底表版本为{self.fp.get('city_master_version', '')}，共{master_total}个城市（发布包中具备城市-季度索引记录的城市数为"
            f"{self.six['cities_in_release_denominator']}个在本期有有效分类留言）。各维度有效分组城市数及该维度覆盖留言占本期总留言比例依次为：{dim_cov_bits}。"
            f"凡某维度属性缺失的城市，只从该维度的分组比较中剔除，不影响其在全国概览和年度趋势中的计入，也不影响其他拥有完整属性的维度；"
            f"底表其他列（如未列入资源型名单标识）不用于填补缺失的经济、收入或人口指标。"
        )
        self._p(p_n3, anchor_name="note_master")

        p_n4 = (
            f"第四，城市属性指标存在横截面年份与代理口径限制。城市规模采用2022年住建部城市建设统计年鉴的城区人口加城区暂住人口代理口径，"
            f"城区人口不等于全市行政区域常住人口，且固定为2022年截面；人均GDP区分官方直接公布值与同年GDP除以同年常住人口推算值两类来源，"
            f"不同城市指标年份存在差异且未做价格平减；居民富裕程度严格使用城镇居民人均可支配收入，不混用全体居民或农村居民收入；"
            f"产业结构主口径对非资源城市二产占比计算25%和75%分位后应用于全部有二产数据的城市，不使用样稿中的40%或60%演示阈值，"
            f"第二产业含建筑业、不等同纯制造业，资源型名单标识独立重叠且未列入不等于没有资源型特征；"
            f"人口结构M值为同一年份常住人口与户籍人口存量差占户籍人口比重，不是年度净迁移率，户籍人口缺失或年份不配对的样本不计算M；"
            f"区域位置使用国家统计局四大经济区域划分，与平台历史华东、华北等传统地理分区字段不同。"
        )
        self._p(p_n4, anchor_name="note_caliber")

        tr = self.trend
        p_n5 = (
            f"第五，跨期比较受覆盖扩张与平台结构限制。本报告趋势窗口采用{tr['window_label']}口径，"
            f"仅纳入窗口季度完整且满足可比留言量与城市数下限的年份（{tr['years'][0]}—{tr['years'][-1]}年），"
            f"观察期内未满足条件的年份（如缺少部分季度或仅个别城市残留尾记录的年份）均不进入长期趋势线；各年只比较相同报告期。"
            f"固定连续城市对照组由在趋势各年均具备完整窗口季度索引记录的{tr['fixed_cohort']['cohort_city_count']}个城市组成，"
            f"其定义和逐年分母已在图4对照表及事实包中完整披露；固定组可减少城市进出样本造成的偏差，但不能消除同一批城市内部平台活跃度与留言结构的变化。"
            f"{PLATFORM_SOURCE_CAVEAT}。"
        )
        self._p(p_n5, anchor_name="note_cov")

        p_n6 = (
            f"第六，语义证据的边界与整体代表性声明。正文所引具体短表述全部来自公开版语义证据文件，其样本来自约199万条去重标注候选池的平台均衡分层抽样"
            f"（每个二级事项抽样上限400条，单平台占比受约束），与发布包全量统计分母不同。正文统一引用“样本中含该表述的比例”，"
            f"分母为该二级事项的抽样样本量（各段已标明样本量数值），该比例既不是聚类簇内部占比，更不是全国留言总体发生率，"
            f"绝不能乘以全量留言人数推断涉及人数。展示前已按明确规则过滤“石沉大海”“十全十美”“严重影响”及客套感谢类空泛或称谓短语；"
            f"轮廓系数偏低的二级事项其短语仅作软语义方向参考，未纳入52项公开抽样的二级事项一律不编写痛点短语。"
            f"内容短语仅用于研究语义归并，不构成新增正式三级标签。最后，留言反映平台收录样本中的诉求表达结构，不等于全体居民的问题发生率；"
            f"描述性差异不解释为因果。本报告全文由确定性统计与模板程序生成，未调用任何外部大模型接口。"
        )
        self._p(p_n6, anchor_name="note_sem")

    # ----- Concise core body-paragraph builders (target 4000-5000 han overall) -----
    def _core_p_block(self, text: str) -> dict:
        t = text.strip()
        for ph in re.findall(r"「([^」]+)」", t):
            self.core_phrases.add(ph)
        return {"type": "p", "text": t}

    def _pick_compact_phrases(self, l2_ids: list[str], max_total: int = 2, per_l2: int = 1, offset: int = 0) -> list[dict]:
        picked: list[dict] = []
        chosen_strings: list[str] = []
        for li, lid in enumerate(l2_ids):
            se = self.sem.get(lid)
            if not se or not se.get("covered"):
                continue
            cands = [p for p in se.get("display_phrases", []) if p in self.allowed_phrases]
            for issue in se.get("concrete_issues", []):
                ph = issue.get("phrase")
                if ph in self.allowed_phrases and ph not in cands:
                    cands.append(ph)
            if cands and offset:
                off = (offset + li) % len(cands)
                cands = cands[off:] + cands[:off]
            got = 0
            for p in cands:
                if p in self.core_phrases or p in chosen_strings:
                    continue
                if any(p in q or q in p for q in chosen_strings):
                    continue
                pct = self.phrase_share_pct(se, p)
                if pct is None:
                    continue
                chosen_strings.append(p)
                picked.append({
                    "l2_id": lid,
                    "l2_name": self.l2_meta.get(lid, {}).get("l2_name", se.get("l2_name", lid)),
                    "n": int(se["sample_n"]),
                    "phrase": p,
                    "pct": pct,
                    "low_sil": bool(se.get("low_silhouette_flag")),
                })
                got += 1
                if got >= per_l2 or len(picked) >= max_total:
                    break
            if len(picked) >= max_total:
                break
        for d in picked:
            self.core_phrases.add(d["phrase"])
        return picked

    def _fmt_compact_phrases(self, picked: list[dict]) -> str:
        if not picked:
            return ""
        if len(picked) == 1:
            d = picked[0]
            s = f"样本中含该表述的比例（分母为抽样样本量）上，{d['l2_name']}（n={istr(d['n'])}）的「{d['phrase']}」为{fmt1(d['pct'])}%"
        elif picked[0]["l2_id"] == picked[1]["l2_id"]:
            d1, d2 = picked[0], picked[1]
            s = (
                f"{d1['l2_name']}抽样样本（n={istr(d1['n'])}）的样本中含该表述的比例（分母为该样本量）分别为"
                f"「{d1['phrase']}」{fmt1(d1['pct'])}%与「{d2['phrase']}」{fmt1(d2['pct'])}%"
            )
        else:
            d1, d2 = picked[0], picked[1]
            s = (
                f"样本中含该表述的比例（分母为各自抽样样本量）上，{d1['l2_name']}（n={istr(d1['n'])}）与{d2['l2_name']}（n={istr(d2['n'])}）的"
                f"「{d1['phrase']}」与「{d2['phrase']}」分别为{fmt1(d1['pct'])}%和{fmt1(d2['pct'])}%"
            )
        if any(d["low_sil"] for d in picked):
            s += "（轮廓偏低仅作软参考）"
        return s

    def _concise_l1_p(self, item: dict, cl: int, phrase_offset: int = 0) -> str:
        t3 = item["top3_l2"]
        oth = item["other_l2_in_l1"]
        if not t3:
            return f"{item['l1_name']}占全部有效分类留言{fmt1(item['share_pct'])}%（{istr(item['count'])}条，第{istr(item['rank'])}位），暂无细分二级事项计数，差异不作因果解释。"
        lid_order = [t3[k]["l2_id"] for k in range(min(2, len(t3)))]
        if cl < 2:
            picked = self._pick_compact_phrases(lid_order[:1], max_total=2, per_l2=2, offset=phrase_offset)
            if len(picked) < 2:
                more = self._pick_compact_phrases(lid_order[1:], max_total=2 - len(picked), per_l2=1, offset=phrase_offset + 1)
                picked.extend(more)
        else:
            picked = self._pick_compact_phrases(lid_order, max_total=1, per_l2=1, offset=phrase_offset)
        if cl == 2:
            if picked:
                d = picked[0]
                ev = f"样本中含该表述的比例（分母为抽样量n={istr(d['n'])}）上「{d['phrase']}」为{fmt1(d['pct'])}%"
            else:
                ev = "前列事项未纳入语义抽样，不推断痛点短语"
            names_c = "、".join(x["l2_name"] for x in t3)
            shs_c = "、".join(f"{fmt1(x['share_in_l1_pct'])}%" for x in t3)
            return (
                f"{item['l1_name']}占全部留言{fmt1(item['share_pct'])}%（{istr(item['count'])}条，第{istr(item['rank'])}位）；"
                f"{names_c}居前列，占本领域{shs_c}"
                f"（分母为该领域留言），前三计{fmt1(item['top3_l2_share_sum_in_l1_pct'])}%、其他占{fmt1(oth['share_in_l1_pct'])}%。{ev}，差异非因果。"
            )
        ev = self._fmt_compact_phrases(picked)
        if not ev:
            dfn = _clean_def(self.l2_meta.get(t3[0]["l2_id"], {}).get("definition", ""))
            ev = f"前列事项未纳入本轮语义抽样（{t3[0]['l2_name']}口径涵盖{dfn}），不推断痛点" if dfn else "前列事项未纳入本轮语义抽样，不推断痛点短语"
        t_names = "、".join(x["l2_name"] for x in t3)
        shs = "、".join(f"{fmt1(x['share_in_l1_pct'])}%" for x in t3)
        txt = (
            f"{item['l1_name']}占全部有效分类留言{fmt1(item['share_pct'])}%（{istr(item['count'])}条，第{istr(item['rank'])}位），"
            f"{t_names}居本领域前三，占本领域留言{shs}（分母为该领域有效留言），前三合计{fmt1(item['top3_l2_share_sum_in_l1_pct'])}%、其他事项占{fmt1(oth['share_in_l1_pct'])}%。"
            f"{ev}，显示头部事项集中但长尾需求并存，不作因果外推。"
        )
        if han_of_text(txt) < 122:
            ls = next((s for s in self.trend["l1_series"] if s["l1_id"] == item["l1_id"]), None)
            if ls:
                txt += f"该领域在{self.trend['years'][0]}年同窗口占比为{fmt1(ls['values_pct'][0])}%，可与长期位次对照阅读。"
        return txt

    def _l1_fact_only_p(self, item: dict) -> str:
        """Real-fact L1 paragraph with no corner-bracket phrase citation (reduces semantic phrase fatigue)."""
        t3 = item["top3_l2"]
        oth = item["other_l2_in_l1"]
        if not t3:
            return f"{item['l1_name']}占全部有效分类留言{fmt1(item['share_pct'])}%（{istr(item['count'])}条，第{istr(item['rank'])}位），暂无细分二级事项计数，不作因果推断。"
        t_names = "、".join(x["l2_name"] for x in t3)
        shs = "、".join(f"{fmt1(x['share_in_l1_pct'])}%" for x in t3)
        ls = next((s for s in self.trend["l1_series"] if s["l1_id"] == item["l1_id"]), None)
        chg_txt = ""
        if ls:
            chg = float(ls["change_pp"])
            direction = "上升" if chg >= 0 else "下降"
            chg_txt = f"同窗口长期对照中该领域占比首尾{direction}{fmt1(abs(chg))}个百分点，"
        return (
            f"{item['l1_name']}占全部有效分类留言{fmt1(item['share_pct'])}%（{istr(item['count'])}条，第{istr(item['rank'])}位），"
            f"{t_names}居本领域前三，占本领域留言分别为{shs}（分母为该领域有效留言），前三合计{fmt1(item['top3_l2_share_sum_in_l1_pct'])}%、"
            f"其他二级事项合计占{fmt1(oth['share_in_l1_pct'])}%；{chg_txt}头部事项集中与细分需求并存，差异不作因果外推。"
        )

    def _short_shape(self, values: list[float]) -> str:
        if len(values) < 2:
            return "序列点少"
        diffs = [values[i + 1] - values[i] for i in range(len(values) - 1)]
        nu = sum(1 for d in diffs if d > 0)
        nd = sum(1 for d in diffs if d < 0)
        if nd == 0 and nu > 0:
            return "总体趋升"
        if nu == 0 and nd > 0:
            return "总体趋降"
        return f"波动变化（升{nu}次降{nd}次）"

    def _concise_trend_l2_p(self, s: dict, k: int, cl: int, phrase_offset: int = 0, with_phrase: bool = True) -> str:
        vals, cvals = s["values_pct"], s["cohort_values_pct"]
        years = self.trend["years"]
        mx, mn = max(vals), min(vals)
        my, mny = _argmax_year(vals, years), _argmin_year(vals, years)
        chg, cchg = s["change_pp"], round(cvals[-1] - cvals[0], 4)
        same = (chg > 0 and cchg > 0) or (chg < 0 and cchg < 0) or (chg == 0 and cchg == 0)
        dir_txt = "方向一致" if same else "方向不同"
        max_p = 2 if cl == 0 else 1
        pk = self._pick_compact_phrases([s["l2_id"]], max_total=max_p, per_l2=max_p, offset=phrase_offset) if with_phrase else []
        if pk:
            ev = self._fmt_compact_phrases(pk) + "。"
        elif with_phrase:
            ev = "该事项未纳入本轮公开语义抽样，不推断痛点短语。"
        else:
            ev = f"统计分母为各年同窗口全部有效分类留言，首尾占比差值为{fmt1(abs(chg))}个百分点（未舍入值计算）。"
        extra_mid = ""
        if cl >= 1 and all(y in years for y in ("2020", "2022")):
            v20, v22 = vals[years.index("2020")], vals[years.index("2022")]
            extra_mid = f"2020年、2022年分别为{fmt1(v20)}%和{fmt1(v22)}%（仅作数值对照）；"
        shp = self._short_shape(vals)
        v19_txt = f"2019年为{fmt1(vals[years.index('2019')])}%，" if "2019" in years else ""
        return (
            f"{s['name']}同窗口占比由{fmt1(vals[0])}%变为{fmt1(vals[-1])}%（变动{fmt1(chg)}个百分点，{shp}；{v19_txt}{extra_mid}"
            f"峰{fmt1(mx)}%在{my}年、谷{fmt1(mn)}%在{mny}年）；{self.trend['fixed_cohort']['cohort_city_count']}城对照组由{fmt1(cvals[0])}%变为{fmt1(cvals[-1])}%"
            f"（变动{fmt1(cchg)}个百分点），方向{dir_txt}。{ev}"
        )

    def _concise_shift_p(self, sh: dict, l1_chg: float, si: int, cl: int, phrase_offset: int = 0, with_phrase: bool = True) -> str:
        inc, dec = sh.get("largest_increase"), sh.get("largest_decrease")
        if not inc or not dec:
            return f"{sh['l1_name']}在基期筛选后样本事项有限，不对其内部消长作定量推断。"
        rel = "超过一级整体变动幅度" if abs(inc["change_pp"]) > abs(l1_chg) else "未超过一级整体变动幅度"
        pk = self._pick_compact_phrases([inc["l2_id"], dec["l2_id"]], max_total=2 if cl == 0 else 1, per_l2=1, offset=phrase_offset) if with_phrase else []
        if pk:
            d = pk[0]
            ev = f"「{d['phrase']}」的样本中含该表述的比例（分母为{d['l2_name']}抽样样本量n={istr(d['n'])}）为{fmt1(d['pct'])}%"
            if len(pk) > 1:
                d2 = pk[1]
                ev += f"，「{d2['phrase']}」为{fmt1(d2['pct'])}%"
            ev += "。"
        elif with_phrase:
            ev = "变动事项未纳入本轮公开语义抽样，不推断痛点短语。"
        else:
            ev = "占比变化按未舍入值计算，分母为各年同窗口全部有效分类留言。"
        return (
            f"{sh['l1_name']}内基期≥0.5%的{sh['eligible_child_l2_n']}个事项中，{inc['l2_name']}由{fmt1(inc['start_share_pct'])}%变为{fmt1(inc['end_share_pct'])}%"
            f"（{fmt1(inc['change_pp'])}个百分点），{dec['l2_name']}由{fmt1(dec['start_share_pct'])}%变为{fmt1(dec['end_share_pct'])}%"
            f"（{fmt1(dec['change_pp'])}个百分点）；领域整体变动{fmt1(l1_chg)}个百分点，{rel}。{ev}"
        )

    def _concise_dim_p(self, d: dict, cl: int) -> str:
        groups = d["groups"]
        master_total = d["master_cities_total"]
        scope_total = self.six["total_classified"] or 1
        sp_sorted = sorted(d["spread_by_l1"], key=lambda s: (-s["spread_pp"], s["l1_id"]))
        top3sp = sp_sorted[:3]
        g_big = max(groups, key=lambda g: (g["topic_ok_rows"], -len(g["group"])))
        g_small = min(groups, key=lambda g: (g["topic_ok_rows"], len(g["group"])))

        cities_seq = "、".join(f"{g['group']}{g['cities']}城占{fmt1(g['share_of_scope_classified_pct'])}%" for g in groups)
        sp_sh = "、".join(f"{s['l1_name']}（{s['max_group']}{fmt1(s['max_share_pct'])}%对{s['min_group']}{fmt1(s['min_share_pct'])}%）" for s in top3sp)
        sp_vals = "/".join(fmt1(s["spread_pp"]) for s in top3sp)

        bl = g_big["top_l2"][0] if g_big["top_l2"] else None
        sl = g_small["top_l2"][0] if g_small["top_l2"] else None
        l2_txt = ""
        if bl and sl:
            l2_txt = f"二级事项上，{g_big['group']}首位{bl['l2_name']}占本组{fmt1(bl['share_in_group_pct'])}%，{g_small['group']}首位{sl['l2_name']}占{fmt1(sl['share_in_group_pct'])}%；"

        ph_txt = ""
        if cl < 2:
            pk = self._pick_compact_phrases([it["l2_id"] for it in (g_big["top_l2"][:3] + g_small["top_l2"][:3])], max_total=1)
            if pk:
                dph = pk[0]
                ph_txt = f"「{dph['phrase']}」样本中含该表述的比例（分母为抽样量n={istr(dph['n'])}）为{fmt1(dph['pct'])}%；"

        best_w = None
        for g in groups:
            for l1r in self.ov["all_l1"][:6]:
                lid = l1r["l1_id"]
                pv = float(g["l1_shares_pooled_dict"].get(lid, 0.0))
                ev = float(g["l1_shares_city_equal_dict"].get(lid, 0.0))
                key = (-abs(pp_diff(pv, ev)), lid)
                if best_w is None or key < best_w[0]:
                    best_w = (key, g, l1r["l1_name"], pv, ev)
        w_txt = ""
        if best_w:
            _, wg, l1nm, pv, ev = best_w
            w_txt = f"{wg['group']}{l1nm}合并占{fmt1(pv)}%、等权{fmt1(ev)}%（差值{fmt1(abs(pp_diff(pv, ev)))}个百分点）；"

        low_txt = ""
        if d["key"] == "population" or d["sample_share_of_cities_pct"] < 50.0:
            low_txt = f"仅{istr(d['sample_cities'])}城有效，不外推全部{master_total}城；"

        ml1 = self.ov["all_l1"][0]
        mlid = ml1["l1_id"]

        def _lead(g: dict) -> dict | None:
            cs = sorted([x for x in g.get("top_l2_by_major_l1", []) if x["major_l1_id"] == mlid], key=lambda x: x["rank_in_l1_in_group"])
            return cs[0] if cs else None

        maj_txt = ""
        if cl == 0:
            lb, ls = _lead(g_big), _lead(g_small)
            if lb and ls:
                maj_txt = f"{ml1['l1_name']}内{g_big['group']}首为{lb['l2_name']}（{fmt1(lb['share_in_l1_in_group_pct'])}%）、{g_small['group']}为{ls['l2_name']}（{fmt1(ls['share_in_l1_in_group_pct'])}%）；"

        out = (
            f"{d['label']}有效{istr(d['sample_cities'])}城（剔缺失{istr(d['missing_cities'])}城占{fmt1(d['missing_share_of_cities_pct'])}%），"
            f"留言覆盖{fmt1(d['message_coverage_share_pct'])}%（分母{istr(scope_total)}条）；各组城市/留言比为{cities_seq}。"
            f"组内合并占比（分母为各组有效留言）极差前三：{sp_sh}，极差{sp_vals}个百分点。{l2_txt}{maj_txt}{ph_txt}{w_txt}{low_txt}"
            f"差异受年份与平台结构影响，不作因果解释。"
        )
        if han_of_text(out) < 230:
            out = out.rstrip("。") + f"；前6位领域平均极差{fmt1(d['descriptive_spread'])}个百分点（分母同组内）。"
        return out

    def _concise_slot_blocks(self, aname: str | None, stext: str, cl: int) -> list[dict]:
        ov, tr = self.ov, self.trend
        years = tr["years"]
        y0, y1 = years[0], years[-1]
        if aname == "abs_1":
            t10 = ov["top10_l1"][:3]
            l123 = "、".join(f"{r['l1_name']}（{fmt1(r['share_pct'])}%）" for r in t10)
            top3l2 = ov["top_l2_overall"]
            l2s = "、".join(f"{r['l2_name']}（{fmt1(r['share_overall_pct'])}%）" for r in top3l2)
            top3_cnt = sum(r["count"] for r in top3l2)
            t3sum = top3_cnt / (ov["denominator_used"] or 1) * 100.0
            return [self._core_p_block(
                f"{self.period_label}全国可比口径有效分类留言为{istr(ov['total_classified'])}条，覆盖{ov['cities_with_classified_rows']}个有留言城市。"
                f"一级领域中{l123}居前三，前五合计{fmt1(ov['top5_share_sum_pct'])}%、前十合计{fmt1(ov['top10_share_sum_pct'])}%，其余领域合计占{fmt1(ov['other_beyond_top10_share_pct'])}%；"
                f"二级事项居前三的为{l2s}，三者合计占全部有效留言{fmt1(t3sum)}%（上述占比分母均为本期有效分类留言）。"
            )]
        if aname == "abs_2":
            wt = tr["window_type"]
            by = {r["l2_id"]: r for r in tr["l2_all_series"]}
            cand = []
            for tid, row in by.items():
                b = row["by_year"]
                s0, s1 = b[y0]["share_pct"], b[y1]["share_pct"]
                if s0 >= 0.5:
                    cand.append((round(s1 - s0, 4), row["l2_name"], s0, s1, tid))
            cand.sort(key=lambda x: (-x[0], x[4]))
            r0 = cand[0] if cand else None
            f0 = cand[-1] if cand else None
            ds = sorted(self.dims, key=lambda d: (-d["descriptive_spread"], d["key"]))
            tr_txt = ""
            if r0 and f0:
                tr_txt = f"{y0}—{y1}年同窗口内，{r0[1]}占比由{fmt1(r0[2])}%变为{fmt1(r0[3])}%（{fmt1(r0[0])}个百分点），{f0[1]}由{fmt1(f0[2])}%变为{fmt1(f0[3])}%（{fmt1(f0[0])}个百分点）；"
            return [self._core_p_block(
                f"长期趋势上，{tr_txt}这一变化伴随城市覆盖扩展，需结合{tr['fixed_cohort']['cohort_city_count']}个固定连续城市组成的对照组阅读以区分覆盖效应。"
                f"城市结构方面，{ds[0]['label']}与{ds[1]['label']}的描述性组间离散度居前"
                f"（平均极差分别为{fmt1(ds[0]['descriptive_spread'])}和{fmt1(ds[1]['descriptive_spread'])}个百分点），但均为样本相关特征，不作因果解释，亦不等同全体居民问题发生率。"
            )]
        if aname == "conc":
            t10 = ov["top10_l1"]
            all_l1 = ov["all_l1"]
            denom = ov["denominator_used"] or 1
            g12 = pp_diff(t10[0]["share_pct"], t10[1]["share_pct"])
            gaps = [(all_l1[i]["share_pct"] - all_l1[i + 1]["share_pct"], i + 1) for i in range(min(11, len(all_l1) - 1))]
            cuts = sorted(sorted(gaps, key=lambda x: (-x[0], x[1]))[:2], key=lambda x: x[1])
            c1, c2 = cuts[0][1], cuts[1][1]
            s1 = sum(r["count"] for r in all_l1[:c1]) / denom * 100.0
            s2 = sum(r["count"] for r in all_l1[c1:c2]) / denom * 100.0
            s3 = sum(r["count"] for r in all_l1[c2:]) / denom * 100.0
            return [self._core_p_block(
                f"头部集中度上，本期前十大领域占全部有效留言的{fmt1(ov['top10_share_sum_pct'])}%、前五位占{fmt1(ov['top5_share_sum_pct'])}%"
                f"（分母为全部有效分类留言{istr(denom)}条），第1位{t10[0]['l1_name']}（{fmt1(t10[0]['share_pct'])}%）领先第2位{fmt1(g12)}个百分点，"
                f"十大之外其余领域仍合计占{fmt1(ov['other_beyond_top10_share_pct'])}%，显示头部集中与多领域并存格局。"
            )]
        if aname == "tiers":
            return []
        if aname and re.fullmatch(r"l1_\d+", aname):
            idx = int(aname.split("_")[1])
            return [self._core_p_block(self._concise_l1_p(ov["top10_l1"][idx], cl))]
        if aname == "trend_l1_bg":
            top5 = tr["top5_l1_series"]
            top3_s = "、".join(f"{s['l1_name']}{fmt1(s['values_pct'][0])}%至{fmt1(s['values_pct'][-1])}%" for s in top5[:3])
            n_small = sum(1 for s in top5 if abs(s["change_pp"]) < 1.0)
            return [self._core_p_block(
                f"一级背景上，{y0}—{y1}年前三领域占比为{top3_s}（分母为各年同窗口有效留言）；前5位中首尾变动小于1个百分点者有{n_small}个，一级位次有延续而内部事项更活跃。"
            )]
        if aname and re.fullmatch(r"trend_l2_\d+", aname):
            k = int(aname.split("_")[2])
            return [self._core_p_block(self._concise_trend_l2_p(tr["top3_l2_series"][k], k, cl))]
        if aname == "shift_intro":
            return [{"type": "note", "text": (
                f"内部结构更替口径说明：选取本期排名前4位一级领域（及补充小节前10位领域）在{y0}年与{y1}年同窗口间比较二级事项占比；"
                f"仅纳入基期（{y0}年同窗口）占全国全部有效分类留言比重≥0.5%的二级事项以避免极小基数噪声；"
                f"此处二级事项占比的分母为各年同窗口全部有效分类留言，非所属一级领域留言数。"
            )}]
        if aname and re.fullmatch(r"shift_\d+", aname):
            si = int(aname.split("_")[1])
            sh = tr["internal_l1_shifts"][si]
            l1s = next((s for s in tr["l1_series"] if s["l1_id"] == sh["l1_id"]), None)
            l1_chg = l1s["change_pp"] if l1s else 0.0
            return [self._core_p_block(self._concise_shift_p(sh, l1_chg, si, cl))]
        if aname == "coverage":
            cov = tr["coverage_by_year"]
            ym = years[len(years) // 2]
            coh = tr["fixed_cohort"]
            excl = tr["excluded_years"]
            ex_note = "未纳入长期趋势的观察年份及具体原因（分母说明：这些年份因窗口不完整或有效留言量不足而不进入趋势分母序列）：" + "；".join(
                f"{e['year']}年{e['window_type']}窗口：{e['reason']}" for e in excl
            )
            return [
                self._core_p_block(
                    f"跨期覆盖变化显著：窗口内有留言城市由{y0}年{istr(cov[y0]['cities_with_data'])}个变为{ym}年{istr(cov[ym]['cities_with_data'])}个、{y1}年{istr(cov[y1]['cities_with_data'])}个，"
                    f"具备窗口全部季度索引记录的城市由{istr(cov[y0]['cities_with_all_quarters_in_window'])}个变为{istr(cov[y1]['cities_with_all_quarters_in_window'])}个；"
                    f"固定连续城市对照组共{coh['cohort_city_count']}城（入选标准为趋势各年均具备完整窗口季度索引记录），被排除的不完整或低覆盖年份共{len(excl)}个（具体原因见注），"
                    f"故跨期差异必须结合全样本与固定组双序列判断，不作简单线性外推。"
                ),
                {"type": "note", "text": ex_note},
            ]
        if aname is None:
            return [{"type": "note", "text": stext}]
        dim_a_map = {f"dim_{d['key']}_a": d for d in self.dims}
        if aname in dim_a_map:
            return [self._core_p_block(self._concise_dim_p(dim_a_map[aname], cl))]
        if re.fullmatch(r"dim_.+_[bc]", aname):
            return []
        if aname == "res_comp_a":
            rc = self.rc
            rg, ng = rc["resource_group"], rc["non_resource_group"]
            f3 = rc["focus_l1"][:3]
            ftxt = "；".join(
                f"{f['l1_name']}资源型{fmt1(f['resource_share_pct'])}%对非资源型{fmt1(f['non_resource_share_pct'])}%（前者较后者{pp_word(f['diff_pp_resource_minus_non'])}）"
                for f in f3
            )
            rt = rg["top_l2"][0]["l2_name"] if rg["top_l2"] else "—"
            nt = ng["top_l2"][0]["l2_name"] if ng["top_l2"] else "—"
            return [self._core_p_block(
                f"产业结构下另有独立重叠的资源型对照（2013国家名单，不与三分类互斥）：资源型{rg['cities']}城留言{istr(rg['topic_ok_rows'])}条（占全部留言{fmt1(rg['share_of_scope_classified_pct'])}%），"
                f"未列入名单{ng['cities']}城留言{istr(ng['topic_ok_rows'])}条（占{fmt1(ng['share_of_scope_classified_pct'])}%）。差异居前的领域为{ftxt}（各组占比分母为该组有效留言）；"
                f"两组组内首位二级事项分别为{rt}与{nt}。未列入名单不等于无资源型特征，且资源型身份与产业分组交叉，上述差异不作因果归因。"
            )]
        if aname == "res_comp_b":
            return []
        if aname == "synth_a":
            ds = sorted(self.dims, key=lambda d: (-d["descriptive_spread"], d["key"]))
            rk_txt = "、".join(f"{d['label']}（{fmt1(d['descriptive_spread'])}）" for d in ds)
            pop_d = self.dims_by_key.get("population", {})
            return [self._core_p_block(
                f"综合六维，按本期前6位一级领域组内占比平均极差实测排序为{rk_txt}（单位：百分点，各组占比分母为各组内有效分类留言），这一排序来自实测而非预设；"
                f"{ds[0]['label']}与{ds[1]['label']}的描述性分化相对更明显，{ds[-1]['label']}相对平缓。但人口结构仅{istr(pop_d.get('sample_cities', 0))}个有效城市，"
                f"低覆盖维度的幅度不宜与高覆盖维度简单等同，全部结论均为平台样本的描述性结构线索。"
            )]
        if aname == "synth_b":
            return []
        if aname == "resp_1":
            hist = self.resp.get("historical_response_efficiency", {})
            dn = hist.get("duration_nonnegative", {})
            if dn.get("median_days") is not None and dn.get("p90_days") is not None:
                return [self._core_p_block(
                    f"政府回应方面，全量正式历史已记录回复时间差（单一回复时间字段，不等同行政办结耗时）在时间非负样本（n={istr(dn['n'])}）中，"
                    f"中位数为{fmt2(dn['median_days'])}天、75分位数为{fmt2(dn.get('p75_days', 0))}天、P90为{fmt2(dn['p90_days'])}天，"
                    f"7天内占比字段为{fmt1(dn.get('within7d_pct', 0.0))}%（分母同为上述{istr(dn['n'])}条非负时间差样本）；该历史口径与本期议题分类分母不同，缺失回复时间不按0天处理。"
                )]
            return [self._core_p_block("政府回应历史时间差分位数据不可用，本报告不对全国历史回应耗时作数值推断。")]
        if aname == "resp_2":
            rc_p = self.bp.get("response_completeness", {})
            mode_n = self.resp.get("response_mode_scope_note", "政府回应方式目前仅有样本研究基础，本报告不列示回应方式占比")
            if rc_p:
                return [self._core_p_block(
                    f"本期城市-季度索引内报告消息{istr(rc_p.get('index_messages_rows', 0))}条中含回复日期记录{istr(rc_p.get('reply_date_present_rows', 0))}条，"
                    f"占{fmt1(rc_p.get('reply_date_present_share_of_messages_pct', 0.0))}%（分母为同期索引报告消息数而非有效分类留言）；"
                    f"索引不含区间明细，故不虚构本期P90。{mode_n}已记录时间差也不等于问题实际解决质量。"
                )]
            return [self._core_p_block(f"{mode_n}本期回复时间分布数据不足，不虚构本期耗时指标。")]
        if aname == "note_den":
            return [self._core_p_block(
                f"分母规则汇总：一级占比分母为同期全部有效分类留言（本期{istr(ov['denominator_used'])}条）；一级领域内二级占比分母为该L1有效分类留言；"
                f"图4二级占比分母为同期全部有效分类留言；城市分组合并占比分母为组内有效分类留言（并附非人口加权的城市等权参考）；"
                f"“占本期全部留言”比例分母为本期全部有效分类留言{istr(ov['total_classified'])}条。所有正文比例按未舍入值计算后四舍五入保留一位小数。"
            )]
        if aname == "note_recon":
            return [{"type": "note", "text": stext}]
        if aname == "note_master":
            return [{"type": "note", "text": stext}]
        if aname in ("note_caliber", "note_cov"):
            return [{"type": "note", "text": stext}]
        if aname == "note_sem":
            sem_note = str((self.fp.get("semantic_display_filter") or {}).get("phrases_display_note", ""))
            return [
                self._core_p_block(
                    "语义短语来自约199万条去重候选池的平台均衡抽样（单个二级事项上限400条），统一引用样本中含该表述的比例（分母为各二级事项抽样样本量），"
                    "非全国发生率；空泛短语已滤除，低轮廓事项仅作软参考，未抽样二级事项不写痛点。内容短语仅用于研究语义归并，不构成新增正式三级标签。"
                    "留言结构不等同全体居民问题发生率，差异不作因果解释。"
                ),
                {"type": "note", "text": sem_note + " 平台留言受收录渠道与用户表达意愿影响，描述性差异不解释为因果；本报告由确定性程序生成，未调用外部大模型接口。"},
            ]
        return [{"type": "note", "text": stext}] if stext else []

    # ----- Alternative paragraph variants per slot for exact word-count control -----
    def _tier_p_text(self) -> str:
        all_l1 = self.ov["all_l1"]
        denom = self.ov["denominator_used"] or 1

        def rng(a: int, b: int) -> str:
            return f"第{a}位" if a == b else f"第{a}—{b}位"

        gaps = [(all_l1[i]["share_pct"] - all_l1[i + 1]["share_pct"], i + 1) for i in range(min(11, len(all_l1) - 1))]
        cuts = sorted(sorted(gaps, key=lambda x: (-x[0], x[1]))[:2], key=lambda x: x[1])
        c1, c2 = cuts[0][1], cuts[1][1]
        s1 = sum(r["count"] for r in all_l1[:c1]) / denom * 100.0
        s2 = sum(r["count"] for r in all_l1[c1:c2]) / denom * 100.0
        s3 = sum(r["count"] for r in all_l1[c2:]) / denom * 100.0
        t1n = "、".join(r["l1_name"] for r in all_l1[:min(c1, 2)])
        t2n = "、".join(r["l1_name"] for r in all_l1[c1:min(c2, c1 + 2)])
        return (
            f"按最大相邻落差（第{c1}/{c1 + 1}位间、第{c2}/{c2 + 1}位间）分三层：{rng(1, c1)}（{t1n}）占{fmt1(s1)}%为第一层，"
            f"{rng(c1 + 1, c2)}（{t2n}等）占{fmt1(s2)}%为第二层，{rng(c2 + 1, len(all_l1))}合计占{fmt1(s3)}%为第三层（分母为本期有效留言）。"
        )

    def _dim_shared_l2_p(self, d: dict) -> str:
        groups = d["groups"]
        common_sets = [set(it["l2_id"] for it in g["top_l2"]) for g in groups]
        common = sorted(set.intersection(*common_sets)) if common_sets and all(common_sets) else []
        if common:
            scored = []
            for tid in common:
                vals = []
                for g in groups:
                    it = next((x for x in g["top_l2"] if x["l2_id"] == tid), None)
                    if it and g["topic_ok_rows"]:
                        vals.append((float(it["count"]) / float(g["topic_ok_rows"]) * 100.0, g["group"]))
                if len(vals) == len(groups):
                    mx = max(vals, key=lambda x: x[0])
                    mn = min(vals, key=lambda x: x[0])
                    scored.append((round(mx[0] - mn[0], 4), tid, mx, mn))
            scored.sort(key=lambda x: (-x[0], x[1]))
            parts = [
                f"{self.l2_meta.get(tid, {}).get('l2_name', tid)}在{mx[1]}组为{fmt1(mx[0])}%、{mn[1]}组为{fmt1(mn[0])}%（组间差{fmt1(sp)}个百分点）"
                for sp, tid, mx, mn in scored[:3]
            ]
            pk = self._pick_compact_phrases([scored[0][1]], max_total=1) if scored else []
            ph = self._fmt_compact_phrases(pk) if pk else ""
            return (
                f"从各组共同进入前五位的二级事项作同项对照（分母均为各组内有效分类留言）：{'；'.join(parts)}。"
                f"{ph + '。' if ph else ''}同一事项在不同组别中仍有明显比例差，说明共性民生问题在不同{d['label']}城市中的相对权重并不相同，差异仅作结构参考。"
            )
        # Fallback: compare top 2 L2 of first and last group with parent L1 names
        g0, g1 = groups[0], groups[-1]
        a_txt = "、".join(f"{x['l2_name']}（{fmt1(x['share_in_group_pct'])}%）" for x in g0["top_l2"][:2])
        b_txt = "、".join(f"{x['l2_name']}（{fmt1(x['share_in_group_pct'])}%）" for x in g1["top_l2"][:2])
        return (
            f"在{d['label']}两端分组对照中，{g0['group']}组前两位二级事项为{a_txt}，{g1['group']}组前两位则为{b_txt}（分母为各自组内有效分类留言）；"
            f"两组属性有效城市分别为{g0['cities']}城和{g1['cities']}城，组内留言分母分别为{istr(g0['topic_ok_rows'])}条和{istr(g1['topic_ok_rows'])}条，具体事项侧重存在差别。"
        )

    def _dim_focus_diff_p(self, d: dict) -> str:
        groups = d["groups"]
        ga, gb = groups[0], groups[-1]
        pa, pb = ga.get("max_positive_diff"), gb.get("max_negative_diff")
        if not pa or not pb:
            return ""
        return (
            f"以本期全国池化占比作参照（全国占比分母为本期全部有效分类留言{istr(self.six['total_classified'])}条），"
            f"{d['label']}的{ga['group']}组相对偏高最明显的是{pa['l1_name']}（组内{fmt1(pa['group_share_pct'])}%对全国{fmt1(pa['national_share_pct'])}%，"
            f"高{fmt1(pa['diff_pp'])}个百分点）；{gb['group']}组相对偏低明显的是{pb['l1_name']}（组内{fmt1(pb['group_share_pct'])}%对全国{fmt1(pb['national_share_pct'])}%，"
            f"相差{fmt1(abs(pb['diff_pp']))}个百分点）。正负向偏离同时存在，进一步说明组间结构并非随机均匀，但也不能据此推断因果。"
        )

    def _extra_compact_variant_text(self, aname: str) -> str | None:
        ov, tr = self.ov, self.trend
        years = tr["years"]
        y0, y1 = years[0], years[-1]
        if aname == "coverage":
            cov = tr["coverage_by_year"]
            return (
                f"窗口内有留言城市由{y0}年{istr(cov[y0]['cities_with_data'])}个变为{y1}年{istr(cov[y1]['cities_with_data'])}个，"
                f"完整季度城市由{istr(cov[y0]['cities_with_all_quarters_in_window'])}个变为{istr(cov[y1]['cities_with_all_quarters_in_window'])}个（分母见趋势表注）；"
                f"固定对照组{tr['fixed_cohort']['cohort_city_count']}城，剔除观察年份{len(tr['excluded_years'])}个（原因见注），跨期变化须双序列对照。"
            )
        if aname == "res_comp_a":
            rc = self.rc
            rg, ng = rc["resource_group"], rc["non_resource_group"]
            f2 = rc["focus_l1"][:2]
            ft = "；".join(f"{f['l1_name']}资源型{fmt1(f['resource_share_pct'])}%对非资源型{fmt1(f['non_resource_share_pct'])}%（前者较后者{pp_word(f['diff_pp_resource_minus_non'])}）" for f in f2)
            return (
                f"资源型（2013名单）{rg['cities']}城留言{istr(rg['topic_ok_rows'])}条（占全部留言{fmt1(rg['share_of_scope_classified_pct'])}%），"
                f"未列入名单{ng['cities']}城{istr(ng['topic_ok_rows'])}条（{fmt1(ng['share_of_scope_classified_pct'])}%）。占比差居前的是{ft}（分母为各组内有效留言）；"
                f"资源型身份与产业三组重叠、未列入不等于非资源，差异不作因果解释。"
            )
        if aname == "synth_a":
            ds = sorted(self.dims, key=lambda d: (-d["descriptive_spread"], d["key"]))
            pop_n = self.dims_by_key["population"]["sample_cities"]
            return (
                f"按前6位一级领域平均极差实测，六维描述性差异居前的是{ds[0]['label']}（{fmt1(ds[0]['descriptive_spread'])}）与{ds[1]['label']}（{fmt1(ds[1]['descriptive_spread'])}），"
                f"{ds[-1]['label']}（{fmt1(ds[-1]['descriptive_spread'])}）相对较小（单位：百分点，占比分母为各组有效留言）。排序来自实测而非预设；"
                f"人口等低覆盖维度仅{istr(pop_n)}城有效，不宜与高覆盖维度简单等同外推。"
            )
        if aname == "resp_1":
            dn = self.resp.get("historical_response_efficiency", {}).get("duration_nonnegative", {})
            if dn.get("median_days") is not None:
                return (
                    f"全量历史已记录回复时间差（单一回复字段，不等同行政办结耗时）在时间非负样本n={istr(dn['n'])}中位数为{fmt1(dn['median_days'])}天、"
                    f"P90为{fmt2(dn['p90_days'])}天，7天内比例字段{fmt1(dn.get('within7d_pct', 0.0))}%（分母同为{istr(dn['n'])}条非负样本）；该全国历史口径独立于本期议题分母。"
                )
            return None
        if aname == "resp_2":
            rc_p = self.bp.get("response_completeness", {})
            return (
                f"本期索引报告消息{istr(rc_p.get('index_messages_rows', 0))}条中含回复日期者占{fmt1(rc_p.get('reply_date_present_share_of_messages_pct', 0.0))}%"
                f"（分母为报告消息而非分类留言）；索引无分位明细故不虚构本期P90。{self.resp.get('response_mode_scope_note', '政府回应方式目前仅有样本研究基础，不列示方式占比')}"
            )
        if aname == "note_den":
            return (
                f"分母规则：一级与图4二级占比分母为同期全部有效分类留言（本期{istr(ov['total_classified'])}条）；一级领域内二级分母为该L1有效留言；"
                f"城市分组pooled分母为组内有效留言（另附城市等权均值）；各组占全部留言比分母为本期全部有效留言{istr(ov['total_classified'])}条。"
            )
        if aname == "note_sem":
            return (
                "语义短语取自约199万去重候选池的平台均衡抽样（单个二级事项样本上限400条），统一用样本中含该表述的比例（分母为该二级事项抽样样本量），不外推全国发生率。"
                "低轮廓仅作软参考，未抽样L2不写痛点；内容短语仅用于研究语义归并，不构成新增正式三级标签；留言结构非全体问题发生率，描述差异非因果。"
            )
        return None

    def _variant_blocks_for_slot(self, aname: str | None, stext: str) -> list[list[dict]]:
        """Generate mutually exclusive paragraph/block-list alternatives for one slot."""
        raw_variants: list[list[dict]] = []
        # Three base lengths from concise builder (cl=2 compact, cl=1 standard, cl=0 rich)
        for cl in (2, 1, 0):
            saved = set(self.core_phrases)
            self.core_phrases = set(saved)
            out = self._concise_slot_blocks(aname, stext, cl)
            self.core_phrases = saved
            raw_variants.append(out)

        if aname and re.fullmatch(r"l1_\d+", aname):
            idx_l1 = int(aname.split("_")[1])
            for off in (3, 7, 11):
                saved = set(self.core_phrases)
                self.core_phrases = set(saved)
                raw_variants.append([self._core_p_block(self._concise_l1_p(self.ov["top10_l1"][idx_l1], 1, phrase_offset=off))])
                self.core_phrases = saved
            raw_variants.append([self._core_p_block(self._l1_fact_only_p(self.ov["top10_l1"][idx_l1]))])

        if aname and re.fullmatch(r"trend_l2_\d+", aname):
            ki = int(aname.split("_")[-1])
            ts = self.trend["top3_l2_series"][ki]
            for off in (2, 4, 6):
                raw_variants.append([self._core_p_block(self._concise_trend_l2_p(ts, ki, 1, phrase_offset=off, with_phrase=True))])
            raw_variants.append([self._core_p_block(self._concise_trend_l2_p(ts, ki, 1, with_phrase=False))])

        if aname and re.fullmatch(r"shift_[0-2]", aname):
            si_x = int(aname.split("_")[-1])
            sh_x = self.trend["internal_l1_shifts"][si_x]
            l1s_x = next((s for s in self.trend["l1_series"] if s["l1_id"] == sh_x["l1_id"]), None)
            l1chg_x = l1s_x["change_pp"] if l1s_x else 0.0
            for off in (2, 4, 6):
                raw_variants.append([self._core_p_block(self._concise_shift_p(sh_x, l1chg_x, si_x, 1, phrase_offset=off, with_phrase=True))])
            raw_variants.append([self._core_p_block(self._concise_shift_p(sh_x, l1chg_x, si_x, 1, with_phrase=False))])

        # Extra variants to give wide han range
        if aname:
            saved = set(self.core_phrases)
            self.core_phrases = set(saved)
            ct = self._extra_compact_variant_text(aname)
            self.core_phrases = saved
            if ct:
                raw_variants.insert(0, [{"type": "p", "text": ct}])

        if aname == "tiers":
            # Always offer the tier paragraph variants plus a 0-han note variant
            tier_txt = self._tier_p_text()
            raw_variants.insert(0, [{"type": "p", "text": tier_txt}])
            raw_variants.append([{"type": "note", "text": "分层补充说明（占比分母为本期全部有效分类留言）：" + stext}])
        elif aname == "trend_l1_bg":
            raw_variants.append([{"type": "note", "text": "一级背景趋势补充（各年占比分母见趋势表注）：" + stext}])
        elif aname and re.fullmatch(r"dim_.+_b", aname):
            dkey = aname[4:-2]
            d = next((x for x in self.dims if x["key"] == dkey), None)
            if d is not None:
                saved = set(self.core_phrases)
                self.core_phrases = set(saved)
                ptxt = self._dim_shared_l2_p(d)
                self.core_phrases = saved
                raw_variants.insert(0, [{"type": "p", "text": ptxt}])
                raw_variants.append([])
        elif aname and re.fullmatch(r"dim_.+_c", aname):
            dkey = aname[4:-2]
            d = next((x for x in self.dims if x["key"] == dkey), None)
            if d is not None:
                ptxt = self._dim_focus_diff_p(d)
                if ptxt:
                    raw_variants.insert(0, [{"type": "p", "text": ptxt}])
            raw_variants.append([])
        elif aname == "shift_3":
            raw_variants.append([])  # optional 4th L1 internal-shift paragraph (3 always in mandatory shift_0..2)
        elif aname in ("note_master", "note_caliber", "note_cov", "note_recon"):
            # Offer concise p versions so controller can choose p or note form
            if aname == "note_master":
                bits = "、".join(f"{d['label']}{d['sample_cities']}城" for d in self.dims)
                raw_variants.insert(0, [self._core_p_block(
                    f"城市属性底表共{self.six['master_cities_total']}城，六维有效分组城市依次为{bits}；缺失属性只在该维度分组剔除、不插补，"
                    f"各维度结论仅适用于各自有效城市集合，尤其低覆盖的人口维度不可外推全部城市。"
                )])
            elif aname == "note_recon":
                raw_variants.insert(0, [self._core_p_block(self._recon_texts()[1])])
            elif aname == "note_caliber":
                eco_cp = self.dims_by_key["economic"]["cutpoints"]
                ind_cp = self.dims_by_key["industry"]["cutpoints"]
                raw_variants.insert(0, [self._core_p_block(
                    f"属性口径上，城市规模为2022年城区人口加暂住人口代理（城区人口非全市常住）；人均GDP本期切点约{fmt1(eco_cp.get('cut1') or 0)}与{fmt1(eco_cp.get('cut2') or 0)}元/人，"
                    f"区分官方公布与同年推算来源；收入严格用城镇口径；产业结构二产非资源下四分位切点为{fmt2(ind_cp.get('q25') or 0)}%、上四分位切点为{fmt2(ind_cp.get('q75') or 0)}%，"
                    f"资源型身份独立重叠；人口M是存量差代理而非年度净迁移率，区域按国家统计局四大地区划分。"
                )])
            elif aname == "note_cov":
                tr = self.trend
                raw_variants.insert(0, [self._core_p_block(
                    f"跨期口径仅纳入{tr['years'][0]}—{tr['years'][-1]}年{tr['window_label']}可比窗口，按各年相同报告期比较；"
                    f"固定连续城市对照组为{tr['fixed_cohort']['cohort_city_count']}个城市（各年均有完整窗口季度索引记录）。"
                    f"{PLATFORM_SOURCE_CAVEAT}。固定组内平台活跃度仍会变动，趋势差值不作简单线性外推。"
                )])
            raw_variants.append([{"type": "note", "text": stext}])
        elif aname == "resp_2":
            stxt = self.bp.get("response_completeness", {})
            raw_variants.append([{"type": "note", "text": (
                f"本期回复覆盖补充（分母为本期城市-季度索引报告消息数{istr(stxt.get('index_messages_rows', 0))}条）：含回复日期记录{istr(stxt.get('reply_date_present_rows', 0))}条，占比分母见正文。" + self.resp.get("response_mode_scope_note", "")
            )}])

        # Deduplicate identical block lists and sort deterministically by (han, canonical)
        seen: set[str] = set()
        uniq: list[list[dict]] = []
        for v in raw_variants:
            # Never allow _p_slot leakage
            clean_v = [b for b in v if b.get("type") != "_p_slot"]
            key = json.dumps(clean_v, ensure_ascii=False, sort_keys=True)
            if key not in seen:
                seen.add(key)
                uniq.append(clean_v)
        uniq.sort(key=lambda v: (compute_han_char_count(v), json.dumps(v, ensure_ascii=False, sort_keys=True)))
        return uniq

    def _dim_band_variants(self, d: dict) -> list[list[dict]]:
        """Build 2-4 distinct real-fact dimension paragraphs all within [230, 305] han."""
        groups = d["groups"]
        master_total = d["master_cities_total"]
        scope_total = self.six["total_classified"] or 1
        sp_sorted = sorted(d["spread_by_l1"], key=lambda s: (-s["spread_pp"], s["l1_id"]))
        top3sp = sp_sorted[:3]
        g_big = max(groups, key=lambda g: (g["topic_ok_rows"], -len(g["group"])))
        g_small = min(groups, key=lambda g: (g["topic_ok_rows"], len(g["group"])))
        cities_seq = "、".join(f"{g['group']}{g['cities']}城占{fmt1(g['share_of_scope_classified_pct'])}%" for g in groups)
        sp_sh = "、".join(f"{s['l1_name']}（{s['max_group']}{fmt1(s['max_share_pct'])}%对{s['min_group']}{fmt1(s['min_share_pct'])}%）" for s in top3sp)
        sp_vals = "/".join(fmt1(s["spread_pp"]) for s in top3sp)
        low_txt = ""
        if d["key"] == "population" or d["sample_share_of_cities_pct"] < 50.0:
            low_txt = f"本维度仅{istr(d['sample_cities'])}城有效，结论严禁外推全部{master_total}城；"
        base = (
            f"{d['label']}有效{istr(d['sample_cities'])}城（剔缺失{istr(d['missing_cities'])}城占{fmt1(d['missing_share_of_cities_pct'])}%，不插补），"
            f"留言覆盖{fmt1(d['message_coverage_share_pct'])}%（分母{istr(scope_total)}条）；各组城市/占全部留言比为{cities_seq}。"
            f"组内合并占比（分母为各组有效留言）极差前三为{sp_sh}，极差{sp_vals}个百分点。{low_txt}"
        )
        bl, sl = (g_big["top_l2"][0] if g_big["top_l2"] else None), (g_small["top_l2"][0] if g_small["top_l2"] else None)
        l2_txt = ""
        if bl and sl:
            l2_txt = f"二级事项上{g_big['group']}首位{bl['l2_name']}占本组{fmt1(bl['share_in_group_pct'])}%，{g_small['group']}首位{sl['l2_name']}占{fmt1(sl['share_in_group_pct'])}%；"

        best_w = None
        for g in groups:
            for l1r in self.ov["all_l1"][:6]:
                lid = l1r["l1_id"]
                pv = float(g["l1_shares_pooled_dict"].get(lid, 0.0))
                ev = float(g["l1_shares_city_equal_dict"].get(lid, 0.0))
                key = (-abs(pp_diff(pv, ev)), lid)
                if best_w is None or key < best_w[0]:
                    best_w = (key, g, l1r["l1_name"], pv, ev)
        w_txt = ""
        if best_w:
            _, wg, l1nm, pv, ev = best_w
            w_txt = f"{wg['group']}{l1nm}合并占{fmt1(pv)}%、城市等权{fmt1(ev)}%（差值{fmt1(abs(pp_diff(pv, ev)))}个百分点、{wg['cities_in_equal_weight_n']}城均值）；"

        tail_noncausal = "上述差异受年份与平台结构影响，仅作描述性参考，不作因果解释。"

        saved = set(self.core_phrases)
        self.core_phrases = set(saved)
        pk = self._pick_compact_phrases([it["l2_id"] for it in (g_big["top_l2"][:3] + g_small["top_l2"][:3])], max_total=1)
        self.core_phrases = saved
        ph_txt = f"「{pk[0]['phrase']}」样本中含该表述的比例（分母为{pk[0]['l2_name']}抽样量n={istr(pk[0]['n'])}）为{fmt1(pk[0]['pct'])}%；" if pk else ""
        saved2 = set(self.core_phrases)
        self.core_phrases = set(saved2)
        pk_b = self._pick_compact_phrases([it["l2_id"] for it in (g_big["top_l2"][:3] + g_small["top_l2"][:3])], max_total=1, offset=3)
        self.core_phrases = saved2
        ph_txt_b = f"「{pk_b[0]['phrase']}」样本中含该表述的比例（分母为{pk_b[0]['l2_name']}抽样量n={istr(pk_b[0]['n'])}）为{fmt1(pk_b[0]['pct'])}%；" if pk_b else ph_txt

        ml1 = self.ov["all_l1"][0]
        mlid = ml1["l1_id"]

        def _lead(g: dict) -> dict | None:
            cs = sorted([x for x in g.get("top_l2_by_major_l1", []) if x["major_l1_id"] == mlid], key=lambda x: x["rank_in_l1_in_group"])
            return cs[0] if cs else None

        lb, ls = _lead(g_big), _lead(g_small)
        maj_txt = ""
        if lb and ls:
            maj_txt = f"{ml1['l1_name']}内{g_big['group']}首为{lb['l2_name']}（占本组该领域{fmt1(lb['share_in_l1_in_group_pct'])}%）、{g_small['group']}为{ls['l2_name']}（{fmt1(ls['share_in_l1_in_group_pct'])}%）；"

        extra2 = ""
        g_mid = groups[1] if len(groups) > 1 else groups[0]
        ml2 = g_mid["top_l2"][0] if g_mid["top_l2"] else None
        if ml2:
            extra2 = f"{g_mid['group']}组首位二级事项则为{ml2['l2_name']}（{fmt1(ml2['share_in_group_pct'])}%）；"
        extra3 = f"另从离散度看，本维度前6位领域平均极差{fmt1(d['descriptive_spread'])}个百分点、全部18领域{fmt1(d['descriptive_spread_all18'])}个百分点；"
        eq_ns = "/".join(str(g["cities_in_equal_weight_n"]) for g in groups)
        extra4 = f"各组进入城市等权计算的有留言城市数依次为{eq_ns}（非人口加权）；"

        fixed_required = l2_txt + w_txt
        rest_facts = [c for c in (maj_txt, extra2, extra3, extra4) if c]
        opt_sets = [
            [c for c in (ph_txt,) + tuple(rest_facts) if c],
            list(rest_facts),  # phrase-free real-fact option 1
            [c for c in (ph_txt_b, extra2, maj_txt, extra4, extra3) if c],
            list(reversed(rest_facts)),  # phrase-free real-fact option 2
        ]
        end_base_han = han_of_text(base + fixed_required + tail_noncausal)
        targets = [max(236, end_base_han + 2), max(266, end_base_han + 32), max(292, end_base_han + 58), max(276, end_base_han + 40)]
        variants: list[list[dict]] = []
        seen_t: set[str] = set()
        for ti, (target, opt_clauses) in enumerate(zip(targets, opt_sets)):
            chosen = ""
            for oc in opt_clauses:
                cand = chosen + oc
                if han_of_text(base + fixed_required + cand + tail_noncausal) <= min(304, target + 10) or (not chosen and ti == 0 and han_of_text(base + fixed_required + cand + tail_noncausal) <= 305):
                    chosen = cand
                if han_of_text(base + fixed_required + chosen + tail_noncausal) >= target:
                    break
            txt = base + fixed_required + chosen + tail_noncausal
            h = han_of_text(txt)
            if h < 230:
                for oc in rest_facts:
                    if oc not in chosen and h < 230:
                        chosen += oc
                        h = han_of_text(base + fixed_required + chosen + tail_noncausal)
                txt = base + fixed_required + chosen + tail_noncausal
            if txt not in seen_t and 230 <= han_of_text(txt) <= 306:
                seen_t.add(txt)
                variants.append([{"type": "p", "text": txt}])
        if not variants:
            variants = [[{"type": "p", "text": base + fixed_required + tail_noncausal}]]
        return variants

    def build_plan_and_variants(self) -> None:
        """Build ordered plan of fixed blocks and slots with their variants."""
        self.plan: list[tuple[str, Any]] = []
        self.slot_variants: list[list[list[dict]]] = []
        self.slot_han: list[list[int]] = []
        self.slot_pen: list[list[int]] = []
        self.slot_names: list[str | None] = []

        # Mandatory p slots (must emit at least one body paragraph)
        mandatory_names = {
            "abs_1", "abs_2", "conc", "tiers", "coverage", "res_comp_a", "synth_a", "resp_1", "resp_2", "note_den", "note_recon", "note_sem",
            "trend_l2_0", "trend_l2_1", "trend_l2_2", "shift_0", "shift_1", "shift_2",
        }
        mandatory_names.update(f"l1_{i}" for i in range(len(self.ov["top10_l1"])))
        mandatory_names.update(f"dim_{d['key']}_a" for d in self.dims)

        for _, block in self.core:
            if block.get("type") != "_p_slot":
                self.plan.append(("fixed", block))
                continue
            aname = block.get("anchor_name")
            variants = self._variant_blocks_for_slot(aname, str(block.get("text", "")))
            if aname in mandatory_names:
                p_variants = [v for v in variants if any(b.get("type") == "p" for b in v)]
                variants = p_variants or [self._concise_slot_blocks(aname, str(block.get("text", "")), 1)]
                if aname and re.fullmatch(r"dim_.+_a", aname):
                    dkey_m = aname[4:-2]
                    d_obj = next((x for x in self.dims if x["key"] == dkey_m), None)
                    if d_obj is not None:
                        variants = self._dim_band_variants(d_obj)
                elif aname and re.fullmatch(r"l1_\d+", aname):
                    in_band = [v for v in variants if 120 <= compute_han_char_count(v) <= 170]
                    if in_band:
                        free_extra = [
                            v for v in variants
                            if v not in in_band and "「" not in "".join(str(b.get("text", "")) for b in v)
                        ][:3]
                        variants = in_band + free_extra
                elif aname and re.fullmatch(r"trend_l2_\d+", aname):
                    in_band = [v for v in variants if compute_han_char_count(v) >= 85]
                    if in_band:
                        variants = in_band
                elif aname and re.fullmatch(r"shift_[0-2]", aname):
                    in_band = [v for v in variants if compute_han_char_count(v) >= 75]
                    if in_band:
                        variants = in_band
            else:
                # Ensure at least one zero-han fallback exists for optional slots (except shift_intro note-only)
                if not any(compute_han_char_count(v) == 0 for v in variants):
                    variants.append([])
            variants = [_sanitize_block_list(v) for v in variants]
            variants.sort(key=lambda v: (compute_han_char_count(v), json.dumps(v, ensure_ascii=False, sort_keys=True)))
            sidx = len(self.slot_variants)
            self.plan.append(("slot", sidx))
            self.slot_variants.append(variants)
            self.slot_han.append([compute_han_char_count(v) for v in variants])
            pens = []
            is_extra_slot = bool(
                (aname and re.fullmatch(r"dim_.+_[bc]", aname)) or aname in ("shift_3", "res_comp_b", "synth_b")
            )
            for v in variants:
                has_p = any(b.get("type") == "p" for b in v)
                if is_extra_slot:
                    pen = 6 if has_p else 0
                else:
                    pen = (0 if has_p else 4)
                pens.append(pen)
            self.slot_pen.append(pens)
            self.slot_names.append(aname)

    def build_core(self, cl: int = 1) -> None:
        self.core = []
        self.named_anchors = {}
        self.chart_counter = 0
        self.used_phrases_by_l2 = {}
        self.opt_items = []
        self.core_phrases = set()
        self.use_slots = True
        self._build_title_and_abstract(cl)
        self._build_top_overall(cl)
        self._build_trends(cl)
        self._build_six_dims(cl)
        self._build_response_and_notes(cl)
        self.use_slots = False
        self.used_phrases_by_l2 = {}
        self.core_phrases = set()
        self.build_plan_and_variants()

def render_report(factpack: dict, period: str | None = None, *, taxonomy_path: Path | None = None) -> dict:
    """Render contract-compliant Phase 9 national report dict deterministically.

    han_char_count [4000, 5000] is achieved by deterministic variant selection
    across paragraph slots, each variant being complete real-fact prose (never
    repeated filler). Given identical factpack and template version, output is
    byte-identical.
    """
    p = period or factpack["default_period"]
    if p not in factpack.get("by_period", {}):
        raise ValueError(f"Period {p!r} not precomputed in factpack; available_periods={factpack.get('available_periods')}")

    fp_sha = canonical_factpack_sha256(factpack)
    comp = _Composer(factpack, p, taxonomy_path=taxonomy_path)
    comp.build_core(1)

    h_table = comp.slot_han
    p_table = comp.slot_pen
    n_slots = len(h_table)
    ideal = 4500

    # Precompute per-variant corner-bracket phrase counters for deterministic overlap-aware selection.
    from collections import Counter

    slot_pc: list[list[dict[str, int]]] = []
    for variants in comp.slot_variants:
        row_pc = []
        for vb in variants:
            c: Counter = Counter()
            for b in vb:
                if b.get("type") == "p":
                    c.update(re.findall(r"「([^」]+)」", str(b.get("text", ""))))
            row_pc.append(dict(c))
        slot_pc.append(row_pc)

    phrase_cnt: Counter = Counter()
    for kind, payload in comp.plan:
        if kind == "fixed" and payload.get("type") == "p":
            phrase_cnt.update(re.findall(r"「([^」]+)」", str(payload.get("text", ""))))

    def overlap_total() -> int:
        return sum(cnt - 1 for cnt in phrase_cnt.values() if cnt > 1)

    def move_delta_ov(slots: list[int], v_old: list[int], v_new: list[int]) -> int:
        aff: set[str] = set()
        for si, vo, vn in zip(slots, v_old, v_new):
            aff.update(slot_pc[si][vo].keys())
            aff.update(slot_pc[si][vn].keys())
        if not aff:
            return 0
        d_ov = 0
        for ph in aff:
            cb = phrase_cnt.get(ph, 0)
            ca = cb
            for si, vo, vn in zip(slots, v_old, v_new):
                ca += slot_pc[si][vn].get(ph, 0) - slot_pc[si][vo].get(ph, 0)
            d_ov += max(0, ca - 1) - max(0, cb - 1)
        return d_ov

    def apply_move_ov(slots: list[int], v_old: list[int], v_new: list[int]) -> None:
        for si, vo, vn in zip(slots, v_old, v_new):
            for ph, cnt in slot_pc[si][vo].items():
                phrase_cnt[ph] = phrase_cnt.get(ph, 0) - cnt
                if phrase_cnt[ph] <= 0:
                    phrase_cnt.pop(ph, None)
            for ph, cnt in slot_pc[si][vn].items():
                phrase_cnt[ph] = phrase_cnt.get(ph, 0) + cnt

    def score_of(cur: int, pen: int, ov: int) -> tuple[int, int, int, int, int]:
        # Hard outer 4000-5000 contract first; then eliminate repeated phrases; then inner [4050,4950] band & closeness to ideal.
        return (
            0 if 4000 <= cur <= 5000 else 1,
            ov,
            0 if 4050 <= cur <= 4950 else 1,
            abs(cur - ideal),
            pen,
        )

    # Start from richest variant per slot, then descend han / overlap toward target
    choice = [max(range(len(row)), key=lambda v: (h_table[s][v], -p_table[s][v])) for s, row in enumerate(h_table)]
    # initialize phrase_cnt from chosen variants cleanly
    phrase_cnt = Counter()
    for kind, payload in comp.plan:
        if kind == "fixed" and payload.get("type") == "p":
            phrase_cnt.update(re.findall(r"「([^」]+)」", str(payload.get("text", ""))))
    for s in range(n_slots):
        for ph, cnt in slot_pc[s][choice[s]].items():
            phrase_cnt[ph] = phrase_cnt.get(ph, 0) + cnt
    cur = sum(h_table[s][choice[s]] for s in range(n_slots))
    pen = sum(p_table[s][choice[s]] for s in range(n_slots))
    cur_ov = overlap_total()

    for _ in range(400):
        cur_score = score_of(cur, pen, cur_ov)
        if cur_score[0] == 0 and cur_ov == 0 and abs(cur - ideal) <= 20:
            break
        best_move = None
        for s in range(n_slots):
            hs, ps = h_table[s], p_table[s]
            c_old = choice[s]
            for v in range(len(hs)):
                if v == c_old:
                    continue
                nxt_c = cur - hs[c_old] + hs[v]
                nxt_p = pen - ps[c_old] + ps[v]
                nxt_ov = cur_ov + move_delta_ov([s], [c_old], [v])
                sc = score_of(nxt_c, nxt_p, nxt_ov)
                if sc < cur_score and (best_move is None or (sc, s, v) < best_move[0]):
                    best_move = ((sc, s, v), nxt_c, nxt_p, nxt_ov, v)
        if best_move is None:
            break
        _, s, v = best_move[0]
        apply_move_ov([s], [choice[s]], [v])
        cur, pen, cur_ov = best_move[1], best_move[2], best_move[3]
        choice[s] = v

    # Pairwise polish (escapes local minima on overlap + han jointly)
    for _ in range(10):
        if score_of(cur, pen, cur_ov)[0] == 0 and cur_ov == 0 and abs(cur - ideal) <= 12:
            break
        cur_score = score_of(cur, pen, cur_ov)
        best_pair = None
        for s1 in range(n_slots):
            h1, pn1 = h_table[s1], p_table[s1]
            c1 = choice[s1]
            for s2 in range(s1 + 1, n_slots):
                h2, pn2 = h_table[s2], p_table[s2]
                c2 = choice[s2]
                base_c = cur - h1[c1] - h2[c2]
                base_p = pen - pn1[c1] - pn2[c2]
                for v1 in range(len(h1)):
                    if v1 == c1:
                        continue
                    for v2 in range(len(h2)):
                        if v2 == c2:
                            continue
                        nxt_c = base_c + h1[v1] + h2[v2]
                        nxt_p = base_p + pn1[v1] + pn2[v2]
                        # fast precheck before overlap delta (cheap prune)
                        pre_sc = (0 if 4000 <= nxt_c <= 5000 else 1,)
                        if pre_sc > (cur_score[0],) and cur_score[0] == 0:
                            continue
                        nxt_ov = cur_ov + move_delta_ov([s1, s2], [c1, c2], [v1, v2])
                        sc = score_of(nxt_c, nxt_p, nxt_ov)
                        if sc < cur_score and (best_pair is None or (sc, s1, s2, v1, v2) < best_pair[0]):
                            best_pair = ((sc, s1, s2, v1, v2), nxt_c, nxt_p, nxt_ov, v1, v2)
        if best_pair is None:
            break
        _, s1, s2, v1, v2 = best_pair[0]
        apply_move_ov([s1, s2], [choice[s1], choice[s2]], [v1, v2])
        choice[s1], choice[s2] = v1, v2
        cur, pen, cur_ov = best_pair[1], best_pair[2], best_pair[3]

    blocks: list[dict] = []
    for kind, payload in comp.plan:
        if kind == "fixed":
            blocks.append(_sanitize_block(payload))
        else:
            blocks.extend(_sanitize_block_list(comp.slot_variants[payload][choice[payload]]))

    # Final reproducibility note (note blocks are not counted in p-block word count)
    pre_han = compute_han_char_count(blocks)
    pre_nsp = compute_non_space_char_count(blocks)
    blocks.append({
        "type": "note",
        "text": (
            f"注：字数复核说明——本报告正文汉字数（正文段落汉字合计）为{pre_han}，正文去空白字符数为{pre_nsp}；"
            f"事实包哈希前16位为{fp_sha[:16]}，模板版本为{TEMPLATE_VERSION}，统计时段为{comp.period_label}。"
        ),
    })
    han_char_count = compute_han_char_count(blocks)
    non_space_char_count = compute_non_space_char_count(blocks)

    report_id = hashlib.sha256((fp_sha + TEMPLATE_VERSION + p).encode("utf-8")).hexdigest()[:32]
    from urllib.parse import quote  # stdlib

    q_period = quote(str(p), safe="")
    base_url = "/api/v1/reports/national-v9/export"
    downloads = {
        "markdown": f"{base_url}?period={q_period}&format=markdown",
        "html": f"{base_url}?period={q_period}&format=html",
        "pdf": f"{base_url}?period={q_period}&format=pdf",
        "xlsx": f"{base_url}?period={q_period}&format=xlsx",
        "docx": f"{base_url}?period={q_period}&format=docx",
        "factpack": f"{base_url}?period={q_period}&format=json",
    }
    period_label_txt = comp.period_label
    return {
        "schema": REPORT_SCHEMA,
        "report_id": report_id,
        "template_version": TEMPLATE_VERSION,
        "period": p,
        "period_label": period_label_txt,
        "title": period_title(p, period_label_txt),
        "release_id": str(factpack.get("release_id", "")),
        "taxonomy_version": str(factpack.get("taxonomy_version", "")),
        "generated_at": str(factpack.get("built_at", "")),
        "factpack_sha256": fp_sha,
        "city_master_version": str(factpack.get("city_master_version", "")),
        "han_char_count": han_char_count,
        "non_space_char_count": non_space_char_count,
        "paid_api_used": False,
        "available_periods": list(factpack.get("available_periods", [])),
        "downloads": downloads,
        "blocks": blocks,
    }
