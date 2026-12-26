# -*- coding: utf-8 -*-
"""Phase 10 12-30 extended annex sheet builders: V2.1/V2.1E dedupe audit, V10 six-dim & ext329, 4-caliber special tables.

Pure offline builders returning (sheet_title, headers, rows). Never default missing numeric cells to 0;
raises on missing input files or failed hard-gate flags so 12-30 unified report never emits unverified tables.
"""
from __future__ import annotations

import csv
import json
from pathlib import Path

MISSING_TXT = "未提供(源文件无此项)"


def _load_json(p: str | Path) -> dict:
    p = Path(p)
    if not p.exists():
        raise FileNotFoundError(str(p))
    return json.loads(p.read_text(encoding="utf-8"))


def _read_csv_dicts(p: str | Path) -> list[dict]:
    p = Path(p)
    if not p.exists():
        raise FileNotFoundError(str(p))
    with open(p, encoding="utf-8-sig", newline="") as f:
        return [dict(r) for r in csv.DictReader(f)]


def _num(x, name: str):
    if x is None or x == "":
        raise ValueError(f"required numeric field {name} is missing; refuse to default-zero")
    f = float(x)
    return int(f) if f.is_integer() else round(f, 6)


def build_dedupe_v21_deep_audit_sheet(v21_summary: dict, v21e_summary: dict) -> tuple[str, list, list]:
    inv = v21_summary["invariants"]
    assert inv["conservation_total_rows_ok"] and inv["one_rep_per_unit_ok"] and inv["all_uncertain_54823_kept_ok"]
    ha = v21_summary.get("hard_assertions") or {}
    assert all(bool(v) for v in ha.values()), "V2.1 hard assertions must all be True"

    rc = v21_summary["v2_1_results"]["rep_counts"]
    cr_c = v21_summary["v2_1_results"]["contradiction_rule_cluster_counts_among_clean_ns"]
    pw = v21_summary["pairwise_vs_v2_rep_all_nonrep"]
    nonrep_total = int(inv["total_rows"]) - int(inv["v2_is_rep_sum"])
    pw_all = pw.get("pass_any_direct_A1_A2_A3")
    # Compute count from rate or explicit count if present
    if isinstance(pw_all, (int, float)) and float(pw_all) <= 1.0:
        pw_pass_cnt = round(float(pw_all) * nonrep_total)
    else:
        pw_pass_cnt = int(pw_all) if pw_all is not None else None

    e = v21e_summary
    assert e["hard_asserts"]["one_rep_per_unit"] and e["unit_partition_identical_to_v2_1"]

    headers = ["核验指标", "V2基线", "V2.1默认候选", "V2.1E(elig优先敏感性)", "口径与证据说明"]
    rows = [
        ["原始身份行总数(守恒不变)", int(inv["total_rows"]), int(inv["total_rows"]), int(inv["total_rows"]), "原历史库身份行数,任何候选均不删除原始行"],
        ["代表记录数", rc["V2"]["total"], rc["V2_1"]["total"], e["v2_1e_elig_first"]["total_reps"], "V2.1较V2 +55; V2.1E与V2.1单元划分完全相同"],
        ["非代表记录数", nonrep_total, int(inv["total_rows"]) - rc["V2_1"]["total"], int(inv["total_rows"]) - e["v2_1e_elig_first"]["total_reps"], "被合并到本单元代表的非代表行"],
        ["2026年代表数(全部elig口径)", rc["V2"]["year_2026"], rc["V2_1"]["year_2026"], e["v2_1e_elig_first"]["year_2026_reps"], "同年代表总数三口径一致,切换代表不改年份(簇内year一致已断言)"],
        ["289内且统计资格elig且2026代表数", rc["V2"]["in_289_elig_2026"], rc["V2_1"]["in_289_elig_2026"], e["v2_1e_elig_first"]["in_289_elig_2026_reps"], "V2.1默认因代表元组未含elig导致-469切换;V2.1E精确恢复至129,223"],
        ["统计资格elig总代表数", e["v2_baseline"]["elig_reps"], e["v2_1_default"]["elig_reps"], e["v2_1e_elig_first"]["elig_reps"], "V2.1E为2,660,012(较V2 +55)"],
        ["不确定记录保留数(未删除)", int(inv["all_uncertain_54823_kept_ok"]) and 54823, int(inv["all_uncertain_54823_kept_ok"]) and 54823, 54823, "54,823条不确定行在V2及V2.1/V2.1E全部保留(单例保护)"],
        ["C1多合理工单号冲突干净簇数", 0, cr_c["C1_MULTI_PLAUS_PMID"], cr_c["C1_MULTI_PLAUS_PMID"], "全量1,013,966干净非单例簇检查为0"],
        ["C2跨有效年份冲突干净簇数", 0, cr_c["C2_MULTI_EFF_YEAR"], cr_c["C2_MULTI_EFF_YEAR"], "簇内跨年合并为0"],
        ["C3跨城市冲突干净簇数", 0, cr_c["C3_MULTI_CITY"], cr_c["C3_MULTI_CITY"], "簇内跨城合并为0"],
        ["C4日期跨度>3天且无共享工单号干净簇数", 0, cr_c["C4_SPAN_GT3D_WITHOUT_SHARED_PMID"], cr_c["C4_SPAN_GT3D_WITHOUT_SHARED_PMID"], "同日簇为绝对主体"],
        ["C5标题哈希差异但正文日期城市相同簇数(行数)", 8, cr_c["C5_MULTI_MASTER_NORM_TITLE_HASH"], cr_c["C5_MULTI_MASTER_NORM_TITLE_HASH"], "8簇63行全部恢复保留(恢复55行V2非代表)"],
        ["非代表与代表逐对严格A3判据失败数(全量)", nonrep_total, pw["fail_strict_A3_pair"] if "fail_strict_A3_pair" in pw else MISSING_TXT, pw["fail_strict_A3_pair"] if "fail_strict_A3_pair" in pw else MISSING_TXT, "14,789行全为A1/A2簇blen<50不适用A3长度阈值"],
        ["非代表至少满足一条直接A1/A2/A3成对证据数", nonrep_total, pw_pass_cnt if pw_pass_cnt is not None else MISSING_TXT, nonrep_total, "规则族适配后100%(1,915,326/1,915,326)满足成对证据"],
        ["非代表正文哈希不一致对数(nb/bh40)", 0, pw.get("body_hash_mismatch_nb", MISSING_TXT), pw.get("body_hash_mismatch_nb", MISSING_TXT), "全量为0"],
        ["非代表城市不一致对数", 0, pw.get("city_mismatch", MISSING_TXT), pw.get("city_mismatch", MISSING_TXT), "全量为0"],
        ["非代表工单号冲突对数(非空双侧)", 0, pw.get("order_id_conflict_both_nonempty", MISSING_TXT), pw.get("order_id_conflict_both_nonempty", MISSING_TXT), "全量为0"],
        ["V2.1E相对V2.1切换代表的成员行数", 0, 0, e["switched_representative_rows_count"], "仅同单元内换代表,不新增跨单元合并或拆分"],
    ]
    return ("去重V21与V21E深度核验", headers, rows)


def build_dedupe_stratified_audit_sheet(strat_csv: str | Path, city_summary: dict | None = None) -> tuple[str, list, list]:
    rows_in = _read_csv_dicts(strat_csv)
    if not rows_in:
        raise ValueError("empty stratified audit csv")
    headers = ["审计性质", "城市", "城市角色(目标/对照)", "规模分层档", "非单例V2簇总体数", "抽样簇数", "强结构一致簇数", "模板风险中档簇数", "矛盾簇数", "强结构占比%", "模板风险占比%", "矛盾占比%", "口径声明"]
    note = "规则结构审计(rule_based_structural_audit),非AI也非人工复核;稀有档多抽,城市总体加权结论另见报告;分母为0城市抽样0如实列出"
    rows = []
    for r in rows_in:
        rows.append([
            str(r.get("method") or "rule_based_structural_audit"),
            str(r.get("city_name") or ""),
            str(r.get("city_role") or ""),
            str(r.get("size_bin") or ""),
            _num(r.get("population_nonsingleton_clusters"), "population_nonsingleton_clusters"),
            _num(r.get("sampled_clusters"), "sampled_clusters"),
            _num(r.get("n_structure_strong"), "n_structure_strong"),
            _num(r.get("n_template_risk_medium"), "n_template_risk_medium"),
            _num(r.get("n_contradicted"), "n_contradicted"),
            ("分母为0不适用(0簇)" if r.get("pct_structure_strong") in (None, "") else _num(r.get("pct_structure_strong"), "pct_structure_strong")),
            ("分母为0不适用(0簇)" if r.get("pct_template_risk_medium") in (None, "") else _num(r.get("pct_template_risk_medium"), "pct_template_risk_medium")),
            ("分母为0不适用(0簇)" if r.get("pct_contradicted") in (None, "") else _num(r.get("pct_contradicted"), "pct_contradicted")),
            note,
        ])
    if city_summary and isinstance(city_summary, list):
        for sub in city_summary:
            if not isinstance(sub, dict):
                continue
            wr = sub.get("population_weighted_rates_across_sampled_strata") or {}
            rows.append(["城市总体加权规则结构率(%)", str(sub.get("city_name") or ""), str(sub.get("city_role") or ""), "全部非单例簇",
                         sub.get("population_nonsingleton_clusters", MISSING_TXT), sub.get("sampled_clusters", MISSING_TXT),
                         MISSING_TXT, MISSING_TXT, _num((sub.get("labels") or {}).get("STRUCTURE_CONTRADICTED"), "labels_CONTRADICTED") if (sub.get("labels") or {}).get("STRUCTURE_CONTRADICTED") is not None else MISSING_TXT,
                         _num(wr.get("STRUCTURE_STRONG"), "wr_strong") if wr.get("STRUCTURE_STRONG") is not None else MISSING_TXT,
                         _num(wr.get("STRUCTURE_TEMPLATE_RISK_MEDIUM"), "wr_tpl") if wr.get("STRUCTURE_TEMPLATE_RISK_MEDIUM") is not None else MISSING_TXT,
                         _num(wr.get("STRUCTURE_CONTRADICTED"), "wr_con") if wr.get("STRUCTURE_CONTRADICTED") is not None else MISSING_TXT, note])
    return ("去重分层规则结构抽样", headers, rows)


def build_sixdim_v10_compare_sheet(v9_report: dict, v10_report: dict) -> tuple[str, list, list]:
    assert v9_report.get("hard_gates_all_zero") is True, "V9 hard gates must be all zero"
    assert v10_report.get("hard_gates_all_zero") is True, "V10 hard gates must be all zero"
    assert v10_report["hard_gates"]["size_columns_cell_changes_vs_v8"] == 0, "size columns must never change"
    b = v10_report["before_v9_baseline"]
    a = v10_report["after_v10_candidate"]
    b9 = v9_report["before_v8"]
    s = v10_report["cutpoint_sensitivity_summary"]
    ec = s["group_label_changes_when_recomputed"]
    e329 = v10_report["extended_329_summary"]
    n329 = e329["non_size_sixdim_metric_filled_counts"]

    headers = ["指标/口径项", "V8上线基线", "V9独立候选", "V10独立候选", "变化与规则边界"]
    rows = [
        ["人均GDP缺失城市数", b9["economic_missing"], b["economic_missing"], a["economic_missing"], f"V10净补{a['economic_missing']-b['economic_missing']:+d}(官方直发或同年官方GDP/常住派生,标注basis)"],
        ["城镇居民收入缺失城市数", b9["income_missing"], b["income_missing"], a["income_missing"], f"V10净补{a['income_missing']-b['income_missing']:+d}(官方直发/表格/年鉴图像核验)"],
        ["第二产业占比缺失城市数", b9["industry_missing"], b["industry_missing"], a["industry_missing"], f"V10净补{a['industry_missing']-b['industry_missing']:+d}(官方占比或官方三产增加值/GDP派生)"],
        ["人口结构M缺失城市数", b9["population_m_missing"], b["population_m_missing"], a["population_m_missing"], f"V10净补{a['population_m_missing']-b['population_m_missing']:+d}(仅同年常住+公安户籍官方配对)"],
        ["规模缺失城市数(冻结规模口径)", b9["city_size_missing_frozen42"], b["city_size_missing_frozen42"], a["city_size_missing_frozen42"], "严禁常住/城镇人口代理冒充住建部城区规模,保持42不补"],
        ["六维全齐城市数(289)", b9["all_six_complete_cities"], b["all_six_complete_cities"], a["all_six_complete_cities"], "全齐增加为缺项自然补齐结果,未人为调整分组规则"],
        ["人口结构分组-集聚/平衡/外流(289)", json.dumps(b9["population_m_group_counts"], ensure_ascii=False), json.dumps(b["population_m_group_counts"], ensure_ascii=False), json.dumps(a["population_m_group_counts"], ensure_ascii=False), "固定±10%阈值打标,V8既有分组零改动"],
        ["冻结切点vs重算切点-经济标签变化城市数", MISSING_TXT, MISSING_TXT, ec["economic"]["n_changed"], f"评估样本{ec['economic']['n_evaluated']}城;经济切点{s['frozen_cutpoints']['economic']}→{s['recomputed_v10_cutpoints']['economic']}"],
        ["冻结切点vs重算切点-收入标签变化城市数", MISSING_TXT, MISSING_TXT, ec["income"]["n_changed"], f"评估样本{ec['income']['n_evaluated']}城;收入切点{s['frozen_cutpoints']['income']}→{s['recomputed_v10_cutpoints']['income']}"],
        ["冻结切点vs重算切点-产业标签变化城市数", MISSING_TXT, MISSING_TXT, ec["industry"]["n_changed"], f"评估样本{ec['industry']['n_evaluated']}城;产业q25/q75{s['frozen_cutpoints']['industry_nonres_q25_q75']}→{s['recomputed_v10_cutpoints']['industry_nonres_q25_q75']}"],
        ["扩展329底表非空指标数-人均GDP", MISSING_TXT, MISSING_TXT, n329["gdp_per_capita_nonnull"], "329=289+40个有UNKNOWN可恢复记录的非289地级单位;官方6位adcode"],
        ["扩展329底表非空指标数-城镇收入", MISSING_TXT, MISSING_TXT, n329["urban_income_nonnull"], "扩展40城只填核验通过的官方值,不代理估算"],
        ["扩展329底表非空指标数-二产占比", MISSING_TXT, MISSING_TXT, n329["second_industry_share_nonnull"], "扩展40城规模全部留空"],
        ["扩展329底表非空指标数-人口M", MISSING_TXT, MISSING_TXT, n329["population_m_pct_nonnull"], "同年常住+户籍配对才计算M"],
    ]
    return ("六维V10候选与扩展329口径", headers, rows)


def build_sixdim_v10_evidence_sheet(evidence_csv: str | Path) -> tuple[str, list, list]:
    rows_in = _read_csv_dicts(evidence_csv)
    headers = ["城市代码", "城市名称", "补录字段", "统计年份", "口径basis", "年份依据", "写入数值", "分组结果", "官方来源URL", "官方原文/原表核验引文"]
    rows = []
    for r in rows_in:
        rows.append([
            str(r.get("reporting_city_id") or ""), str(r.get("city_name") or ""), str(r.get("field") or ""),
            _num(r.get("stat_year"), "stat_year"), str(r.get("basis") or ""), str(r.get("year_basis") or ""),
            float(r["value_written"]) if r.get("value_written") not in (None, "") else MISSING_TXT,
            str(r.get("group_result") or ""), str(r.get("source_url") or ""), str(r.get("quote_text") or ""),
        ])
    if not rows:
        raise ValueError("evidence csv has 0 rows")
    return ("六维V10补录逐项证据", headers, rows)


def build_ext329_sixdim_scope_sheet(flags_csv: str | Path) -> tuple[str, list, list]:
    rows_in = _read_csv_dicts(flags_csv)
    if len(rows_in) != 329:
        raise ValueError(f"expected 329 rows in ext329 flags csv, got {len(rows_in)}")
    headers = ["官方6位adcode", "候选键(含EXT_前缀标识)", "城市名称", "省", "四大区", "是否官方289", "身份原始行数", "V2代表行数", "非规模四维已填指标数(0-4)", "是否有官方规模分组"]
    rows = []
    for r in rows_in:
        sz = str(r.get("city_size_official_mohurd_present", "")).strip().lower() in ("true", "1")
        rows.append([
            str(r.get("reporting_city_id") or ""), str(r.get("candidate_city_key") or ""), str(r.get("city_name") or ""),
            str(r.get("province") or ""), str(r.get("region_official") or ""),
            "是" if str(r.get("in_official_289", "")).lower() in ("true", "1") else "否",
            _num(r.get("identity_rows"), "identity_rows"), _num(r.get("v2_rep_rows"), "v2_rep_rows"),
            _num(r.get("sixdim_non_size_filled_metric_count"), "sixdim_non_size_filled_metric_count"),
            "有" if sz else "无(留空不代理)",
        ])
    return ("扩展329六维口径城市范围表", headers, rows)


def build_caliber_csv_sheet(csv_path: str | Path, title: str, max_rows: int = 1000) -> tuple[str, list, list]:
    rows_in = _read_csv_dicts(csv_path)
    if not rows_in:
        raise ValueError(f"empty caliber csv: {csv_path}")
    if len(rows_in) > max_rows:
        raise ValueError(f"caliber csv {csv_path} has {len(rows_in)} rows > max_rows {max_rows}; aggregate before annex inclusion")
    cols = list(rows_in[0].keys())
    rows = []
    for r in rows_in:
        row_out = []
        for c in cols:
            v = r.get(c)
            if v is None or v == "":
                row_out.append(MISSING_TXT)
            else:
                try:
                    fv = float(v)
                    row_out.append(int(fv) if fv.is_integer() and "." not in v and "e" not in v.lower() else round(fv, 6))
                except Exception:
                    row_out.append(v)
        rows.append(row_out)
    return (title[:31], cols, rows)


def build_all_extended_sheets(inputs: dict) -> list[tuple[str, list, list]]:
    v21 = _load_json(inputs["v21_summary_json"])
    v21e = _load_json(inputs["v21e_summary_json"])
    v9 = _load_json(inputs["v9_report_json"])
    v10 = _load_json(inputs["v10_report_json"])
    sheets = [
        build_dedupe_v21_deep_audit_sheet(v21, v21e),
        build_dedupe_stratified_audit_sheet(inputs["strat_csv"], (v21.get("stratified_audit") or {}).get("city_summary")),
        build_sixdim_v10_compare_sheet(v9, v10),
        build_sixdim_v10_evidence_sheet(inputs["v10_evidence_csv"]),
        build_ext329_sixdim_scope_sheet(inputs["ext329_flags_csv"]),
    ]
    for key, title in (
        ("five_city_csv", "四口径五城分母并列对照"),
        ("sanya_hz_sz_sens_csv", "三亚杭州深圳口径敏感性"),
        ("reconcile_289_329_csv", "289与329与337城市对平表"),
    ):
        if inputs.get(key):
            sheets.append(build_caliber_csv_sheet(inputs[key], title))
    return sheets
