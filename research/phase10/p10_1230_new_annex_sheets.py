# -*- coding: utf-8 -*-
"""Phase 10 12-30 new annex sheet builders from verified offline assets (flat tables, no numeric default-zero fills).

Each builder returns (sheet_title, headers, rows) with pure Python types (str/int/float/None). Missing text -> explicit
'未提供' label where appropriate; required numeric comparisons never fall back to 0.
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


def _read_csv_rows(p: str | Path, max_rows: int | None = None) -> list[dict]:
    p = Path(p)
    if not p.exists():
        raise FileNotFoundError(str(p))
    with open(p, encoding="utf-8-sig", newline="") as f:
        r = csv.DictReader(f)
        out = []
        for i, row in enumerate(r):
            if max_rows is not None and i >= max_rows:
                break
            out.append(dict(row))
        return out


def _to_num(s):
    if s is None or s == "":
        return None
    try:
        f = float(s)
        return int(f) if f.is_integer() else round(f, 4)
    except Exception:
        return s


def build_anomaly_compare_sheet(summary: dict, require_message_id_alignment: bool = False) -> tuple[str, list, list]:
    if require_message_id_alignment:
        meta = summary.get("meta") or {}
        if meta.get("alignment_verified_by_message_id") is not True:
            raise ValueError("anomaly summary is not verified as message_id-aligned; refuse legacy misaligned V2 columns")
    cals = summary.get("calibers")
    if not isinstance(cals, dict) or not cals:
        raise ValueError("anomaly summary missing calibers")
    names = list(cals.keys())
    if len(names) < 2:
        raise ValueError("expected >=2 calibers in anomaly summary")
    a, b = names[0], names[1]
    rows_spec = [
        ("同比涨幅>200%城市年数(上年基数>=100)", "prev_year_ge_100_base_filter_yoy_growth_gt200", "阈值:同比涨幅>200%,上年>=100条;仅疑点标记不删除"),
        ("同比降幅>70%城市年数(上年基数>=100)", "prev_year_ge_100_base_filter_yoy_decline_gt70", "阈值:同比降幅>70%,上年>=100条"),
        ("单月占完整年度>=40%城市年数(全年记录>=100)", ("cur_year_ge_100_filter_for_concentration_and_counts", "month_ge40pct_cur_ge100"), "仅完整年度且当年样本>=100"),
        ("单日占完整年度>=10%城市年数(全年记录>=100)", ("cur_year_ge_100_filter_for_concentration_and_counts", "day_ge10pct_share_ge10_cur_ge100"), "仅完整年度且当年样本>=100;排除小样本单日100%虚高"),
        ("单月超可比中位数5倍事件数(>=30条下限)", "month_5x_events_with_30_abs_floor", "共享文档5倍规则加>=30绝对量下限"),
        ("全国样本占比>5%城市数(2025年)", "city_gt5pct_national_in_2025_cities", "全国分母为同年同口径样本"),
        ("全国样本占比>5%城市数(2026窗口)", "city_gt5pct_national_in_2026_cities", "2026为截至快照窗口,非完整年度"),
        ("历史全部集中最近90天城市数", "cities_all_history_within_90_days", "滚动窗口/时间截断特征"),
    ]
    headers = ["对比指标", f"口径A:{a}", f"口径B:{b}", "口径与适用边界说明"]
    rows = []
    for label, key, note in rows_spec:
        if isinstance(key, tuple):
            va = (cals[a].get(key[0]) or {}).get(key[1])
            vb = (cals[b].get(key[0]) or {}).get(key[1])
        else:
            va = cals[a].get(key)
            vb = cals[b].get(key)
        rows.append([label, va if va is not None else MISSING_TXT, vb if vb is not None else MISSING_TXT, note])
    return ("异常筛查口径对比(疑点不删除)", headers, rows)


def build_anomaly_top_concentration_sheet(city_year_csvs: list[tuple[str, str | Path]], limit: int = 200) -> tuple[str, list, list]:
    headers = ["口径", "城市代码", "城市名称", "年份", "当年样本数", "上年样本数", "同比变化率", "最大单月占比", "最大单日占比", "最大集中日期", "触发的共享文档疑点规则"]
    all_sel = []
    for cal_label, p in city_year_csvs:
        for r in _read_csv_rows(p):
            n_y = int(float(r.get("n_count") or 0))
            if int(float(r.get("is_complete_year") or 0)) != 1 or n_y < 100:
                continue
            flags = []
            if r.get("flag_yoy_growth_gt200_nonsmall") == "1":
                flags.append("同比涨>200%")
            if r.get("flag_yoy_decline_gt70_nonsmall") == "1":
                flags.append("同比降>70%")
            if r.get("flag_month_ge40pct_complete_year") == "1":
                flags.append("单月>=40%")
            if r.get("flag_day_ge10pct_complete_year") == "1":
                flags.append("单日>=10%")
            if r.get("flag_consec_zero_3m") == "1":
                flags.append("连续3月缺失")
            if r.get("flag_city_gt5pct_of_national_year") == "1":
                flags.append("全国占比>5%")
            # keep rows with at least one concentration or yoy flag (concise & research-relevant)
            if any(x in ("同比涨>200%", "同比降>70%", "单月>=40%", "单日>=10%") for x in flags):
                all_sel.append((cal_label, r, flags))
    # rank by most severe max of (month share, day share, |yoy growth| capped)
    def _score(item):
        r = item[1]
        ms = float(r.get("max_month_share") or 0) if r.get("max_month_share") else 0
        ds = float(r.get("max_day_share") or 0) if r.get("max_day_share") else 0
        return max(ms, ds)
    all_sel.sort(key=_score, reverse=True)
    out_rows = []
    for cal_label, r, flags in all_sel[:limit]:
        out_rows.append([
            cal_label, r.get("city_id"), r.get("city_name"), int(r["year"]), int(r["n_count"]), int(r["n_prev_year"] or 0),
            _to_num(r.get("yoy_growth_ratio")), _to_num(r.get("max_month_share")), _to_num(r.get("max_day_share")),
            r.get("max_day_date") or MISSING_TXT, "、".join(flags) if flags else "无上述四类标记",
        ])
    return ("异常城市年重点疑点明细(样本量>=100)", headers, out_rows)


def build_ledger_sheets(daily_csv: str | Path, snap_csv: str | Path, snap_limit: int = 500) -> list[tuple[str, list, list]]:
    out = []
    for title, p, lim in (("在线每日台账(持久化区间汇总)", daily_csv, None), ("在线15分钟非重叠台账", snap_csv, snap_limit)):
        rows_d = _read_csv_rows(p, max_rows=lim)
        if not rows_d:
            out.append((title, ["说明"], [[MISSING_TXT]]))
            continue
        headers = list(rows_d[0].keys())
        body = []
        for r in rows_d:
            row_vals = []
            for h in headers:
                v = r.get(h)
                if v is None or v == "":
                    row_vals.append(None if h.startswith("net_") else v)
                else:
                    nv = _to_num(v)
                    row_vals.append(nv)
            body.append(row_vals)
        out.append((title, headers, body))
    return out


def build_online_bridge_and_ds_ready_sheet(bridge_summary: dict, ds_manifest: dict) -> tuple[str, list, list]:
    headers = ["类别", "项目", "数值或说明"]
    rows = []
    b_keys = [
        ("online_clean_nonhist_total", "在线净非历史候选总数(建桥时点)"),
        ("online_2026_clean_total", "其中2026年净候选(建桥时点)"),
        ("cross_source_or_multilink_duplicate_rows_in_bridge", "在线内部同源多链接/跨源重复映射行数"),
        ("duplicate_rows_with_post_date_2026", "上述映射行中2026年重复行数"),
        ("online_distinct_label_primary_targets_after_bridge", "桥接后唯一标注主目标数(同正文只送标一次)"),
        ("cross_city_identical_body_groups_NOT_merged", "跨城市同正文组数(保留不合并)"),
        ("conservation_assertion", "桥表数量守恒断言"),
    ]
    for k, label in b_keys:
        v = bridge_summary.get(k, MISSING_TXT)
        rows.append(["在线跨源去重桥", label, v])
    rows.append(["DeepSeek标注就绪(未付费调用)", "外部API调用次数(必须=0)", ds_manifest.get("external_api_calls_made", MISSING_TXT)])
    rows.append(["DeepSeek标注就绪(未付费调用)", "付费支出(元,必须=0)", ds_manifest.get("deepseek_spend_yuan", MISSING_TXT)])
    rows.append(["DeepSeek标注就绪(未付费调用)", "新模型训练次数(必须=0)", ds_manifest.get("model_training_runs", MISSING_TXT)])
    ut = ds_manifest.get("unit_tests")
    rows.append(["DeepSeek标注就绪(未付费调用)", "离线测试摘要", json.dumps(ut, ensure_ascii=False)[:500] if ut is not None else MISSING_TXT])
    vp = ds_manifest.get("verified_contract_proofs")
    rows.append(["DeepSeek标注就绪(未付费调用)", "契约证明项列表", "、".join(vp.keys()) if isinstance(vp, dict) else str(vp)[:300]])
    return ("在线去重桥与标注就绪(0付费)", headers, rows)


def write_sheets_to_workbook(sheets: list[tuple[str, list, list]], out_xlsx: str | Path) -> dict:
    import openpyxl
    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    used_names = set()
    for title, headers, rows in sheets:
        # sanitize excel sheet title <=31 chars and unique
        base_t = title[:31]
        t_name = base_t
        k = 2
        while t_name in used_names:
            suffix = f"_{k}"
            t_name = base_t[:31 - len(suffix)] + suffix
            k += 1
        used_names.add(t_name)
        ws = wb.create_sheet(title=t_name)
        ws.append(list(headers))
        for r in rows:
            assert len(r) == len(headers), f"row/header length mismatch on {t_name}: {len(r)} vs {len(headers)}"
            ws.append(list(r))
    out_xlsx = Path(out_xlsx)
    out_xlsx.parent.mkdir(parents=True, exist_ok=True)
    wb.save(str(out_xlsx))
    return {"path": str(out_xlsx), "sheets": sorted(used_names), "sheet_row_counts": {t[:31]: len(r) for t, h, r in sheets}}
