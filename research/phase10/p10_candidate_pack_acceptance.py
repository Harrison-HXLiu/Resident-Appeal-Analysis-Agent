"""Phase 10 rolling candidate release isolated acceptance & consistency audit (READ-ONLY on release).

Never modifies release files, never writes to production DB, never emits resident text/PII values:
all PII residual scans return only aggregate counts and record_id hash prefixes for review triage.
"""
import hashlib
import json
import os
import re
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pandas as pd

SNAP_PQ = Path("/root/autodl-tmp/p93_persistent/phase9_final_snapshot_20261223T181727Z/data/canonical_candidates_latest.parquet")
MAN_P = Path("/root/autodl-tmp/p93_persistent/candidate_asset/MANIFEST_LATEST.json")
OUT_P = Path("/root/autodl-tmp/p93_persistent/phase10_metrics/p10_candidate_pack_isolated_acceptance.json")


def main():
    t0 = time.time()
    man_p = Path(os.environ.get("P10_ACC_MANIFEST_PATH", str(MAN_P)))
    out_p = Path(os.environ.get("P10_ACC_OUT_PATH", str(OUT_P)))
    man = json.loads(man_p.read_text(encoding="utf-8"))
    rel_dir = Path(man["release_dir"])
    c_pq = rel_dir / "canonical_candidates_latest.parquet"
    today_bj = time.strftime("%Y-%m-%d", time.gmtime(time.time() + 8 * 3600))
    fut_bucket_name = f"未来日期(>{today_bj})"

    ref_schema = pq.ParquetFile(str(SNAP_PQ)).schema_arrow
    pf = pq.ParquetFile(str(c_pq))
    cur_schema = pf.schema_arrow
    schema_names_equal = cur_schema.names == ref_schema.names
    schema_exact_equal = cur_schema.equals(ref_schema, check_metadata=False)

    cols_need = [
        "record_id", "message_id", "dataset_origin", "post_date", "reply_date", "first_reply_date", "imported_at",
        "has_reply", "reply_masked", "content_masked", "title_masked", "department_masked", "reporting_city_id",
        "mapping_status", "classification_status", "statistics_eligible", "text_values_are_masked", "synthetic",
        "body_low_info_after_redaction", "response_efficiency_days", "response_efficiency_status", "source_family",
    ]
    df = pf.read(columns=cols_need).to_pandas()
    n = len(df)
    cls_vc = df["classification_status"].value_counts(dropna=False).to_dict()
    se_vc = df["statistics_eligible"].value_counts(dropna=False).to_dict()
    masked_flag_vc = df["text_values_are_masked"].value_counts(dropna=False).to_dict()
    syn_vc = df["synthetic"].value_counts(dropna=False).to_dict()

    # Bloodline (batch origin) mapping - orthogonal to real post_date year
    def bloodline(org):
        s = str(org or "")
        if s.startswith("online_public_message_autodl_live"):
            return "在线自动采集新增_AutoDL实时源"
        if s.startswith("online_public_message_p92"):
            return "在线自动采集新增_早期p92源"
        if s.startswith("local_uningested_xlsx"):
            return "历史未标注Excel候选_含导入文件中的历史与2026留言"
        return "其他来源:" + s

    df["bloodline"] = df["dataset_origin"].map(bloodline)
    pd_str = df["post_date"].astype(str).str[:10]
    year_s = pd_str.str[:4]
    # classify date quality bucket
    date_bucket = pd.Series("正常日期", index=df.index)
    date_bucket[~year_s.str.match(r"^\d{4}$", na=False)] = "日期缺失或非ISO"
    valid_yr = pd.to_numeric(year_s, errors="coerce")
    date_bucket[(date_bucket == "正常日期") & (valid_yr < 1900)] = "异常早期日期(<1900)"
    date_bucket[(date_bucket == "正常日期") & (pd_str > today_bj)] = fut_bucket_name
    date_bucket[(date_bucket == "正常日期") & (pd_str >= "2026-01-01") & (pd_str <= today_bj)] = "2026年留言日期"
    date_bucket[(date_bucket == "正常日期") & (valid_yr < 2026) & (valid_yr >= 1900)] = "2025及更早留言日期(含1900-1999待查)"  # refine below
    pre_2000_mask = (date_bucket == "2025及更早留言日期(含1900-1999待查)") & (valid_yr < 2000)
    date_bucket[pre_2000_mask] = "异常早期日期(1900-1999待查)"
    df["date_bucket"] = date_bucket

    cross_blood_date = pd.crosstab(df["bloodline"], df["date_bucket"], margins=True)
    cross_dict = {str(idx): {str(k): int(v) for k, v in row.items()} for idx, row in cross_blood_date.iterrows()}

    # 2026 subset monthly & city coverage by bloodline
    sub26 = df[df["date_bucket"] == "2026年留言日期"]
    m26_by_blood = {}
    for b, g in sub26.groupby("bloodline"):
        months = g["post_date"].astype(str).str[:7].value_counts().sort_index().to_dict()
        m26_by_blood[b] = {
            "rows": int(len(g)),
            "distinct_reporting_city_ids": int(g["reporting_city_id"].dropna().astype(str).nunique()),
            "reply_body_rate_pct": round(100.0 * float(g["reply_masked"].fillna("").astype(str).str.len().gt(0).mean()), 2),
            "by_month": {str(k): int(v) for k, v in months.items()},
        }

    # Reply updates parquet: confirm version updates on existing record_ids, NOT new independent messages
    ru_p = rel_dir / "reply_updates_latest.parquet"
    ru_info = {}
    if ru_p.is_file():
        t_ru = pq.read_table(str(ru_p))
        ru_cols = t_ru.column_names
        id_col = "record_id" if "record_id" in ru_cols else ("canonical_record_id" if "canonical_record_id" in ru_cols else ru_cols[0])
        ru_ids = set(str(x) for x in t_ru[id_col].to_pylist() if x is not None)
        canon_ids = set(df["record_id"].astype(str).tolist())
        overlap = len(ru_ids & canon_ids)
        ru_info = {
            "file": ru_p.name, "rows": int(t_ru.num_rows), "distinct_join_id_count": len(ru_ids), "join_column_used": id_col,
            "overlap_with_canonical_record_ids": overlap,
            "overlap_share_pct_of_distinct_join_ids": (round(100.0 * overlap / len(ru_ids), 2) if ru_ids else None),
            "version_evolution_contract_note": "回复更新是同一record_id的版本演进，独立差分批次存储，绝不计入新增独立留言行数；当前release差分批次行数以rows字段实测为准",
            "columns": ru_cols[:15],
        }
        try:
            import sqlite3
            c_db = sqlite3.connect("file:/ssd/rads_phase91/online_crawl/crawl_state.sqlite?mode=ro", uri=True)
            counters = dict(c_db.execute("SELECT k, v FROM p94_scheduler_counters").fetchall())
            ru_info["scheduler_cumulative_reply_counters"] = {k: counters.get(k) for k in ("reply_refresh_enqueued_total", "reply_version_updates_total", "reply_checks_completed_total", "reply_unchanged_checks_total", "reply_refresh_error_backoffs_total")}
        except Exception as e:
            ru_info["scheduler_cumulative_reply_counters_error"] = str(e)

    # Bridge / source membership traceability
    trace_info = {}
    for fn in ("all_source_members_latest.parquet", "cross_source_dedupe_bridge_latest.parquet"):
        fp = rel_dir / fn
        if fp.is_file():
            tb = pq.read_table(str(fp))
            trace_info[fn] = {"rows": int(tb.num_rows), "columns": tb.column_names[:20]}
    # coverage of canonical record_id in all_source_members via any record-id-like column
    sm_p = rel_dir / "all_source_members_latest.parquet"
    sm_cov = None
    if sm_p.is_file():
        sm_t = pq.read_table(str(sm_p)).to_pandas()
        cand_cols = [c for c in sm_t.columns if "record_id" in c or "canonical" in c.lower()]
        best_cov = 0.0
        best_col = None
        canon_set = set(df["record_id"].astype(str).tolist())
        for c in cand_cols:
            vals = set(sm_t[c].dropna().astype(str).tolist())
            inter = len(vals & canon_set)
            cov = 100.0 * inter / max(1, len(canon_set))
            if cov > best_cov:
                best_cov, best_col = cov, c
        sm_cov = {"best_matching_column": best_col, "canonical_record_id_coverage_pct_in_source_members": round(best_cov, 3)}

    # Date & reply interval consistency
    rd_str = df["reply_date"].astype(str).str[:10]
    rd_ok = rd_str.str.match(r"^\d{4}-\d{2}-\d{2}$", na=False) & (rd_str != "None")
    pd_ok = pd_str.str.match(r"^\d{4}-\d{2}-\d{2}$", na=False)
    neg_reply_interval = df[rd_ok & pd_ok & (rd_str < pd_str)]
    eff_num = pd.to_numeric(df["response_efficiency_days"], errors="coerce")
    eff_neg = int((eff_num < 0).sum())
    eff_gt3650 = int((eff_num > 3650).sum())

    # Text quality & masked field lengths
    blen = df["content_masked"].fillna("").astype(str).str.len()
    tlen = df["title_masked"].fillna("").astype(str).str.strip().str.len()
    rblen = df["reply_masked"].fillna("").astype(str).str.strip().str.len()
    low_info_flag_n = int(df["body_low_info_after_redaction"].fillna(False).astype(bool).sum()) if "body_low_info_after_redaction" in df.columns else None

    # PII residual scan in server RAM only; output counts + hashed record_id prefixes only
    re_phone = re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)")
    re_id = re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)")
    pii_res = {}
    for col in ("title_masked", "content_masked", "reply_masked"):
        vals = df[col].fillna("").astype(str).tolist()
        rids = df["record_id"].astype(str).tolist()
        phone_rows = 0
        id_rows = 0
        sample_rid_hash_prefixes = []
        for s, rid in zip(vals, rids):
            if not s:
                continue
            hp = bool(re_phone.search(s))
            hi = bool(re_id.search(s))
            if hp:
                phone_rows += 1
            if hi:
                id_rows += 1
            if (hp or hi) and len(sample_rid_hash_prefixes) < 20:
                sample_rid_hash_prefixes.append(hashlib.sha256(rid.encode()).hexdigest()[:16])
        pii_res[col] = {
            "phone_regex_suspect_rows": phone_rows,
            "idcard_regex_suspect_rows": id_rows,
            "note": "正则命中含长编号/时间串等假阳性可能，仅作疑似残留复核队列指标；不输出任何号码或正文",
            "sample_review_record_sha256_prefix16": sample_rid_hash_prefixes[:5],
        }

    # 2026 online strict vs historical baseline summary for cross-report linkage
    online_only = df[df["bloodline"].str.startswith("在线自动采集新增")]
    online_2026 = online_only[online_only["date_bucket"] == "2026年留言日期"]

    out = {
        "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "release_dir": str(rel_dir),
        "manifest_built_at_utc": man.get("built_at_utc"),
        "canonical_rows_total": int(n),
        "canonical_distinct_record_ids": int(df["record_id"].nunique()),
        "duplicate_record_id_extra_rows": int(n - df["record_id"].nunique()),
        "schema_58_names_equal": bool(schema_names_equal),
        "schema_58_exact_arrow_types_equal": bool(schema_exact_equal),
        "classification_status_counts": {str(k): int(v) for k, v in cls_vc.items()},
        "statistics_eligible_counts": {str(k): int(v) for k, v in se_vc.items()},
        "text_values_are_masked_counts": {str(k): int(v) for k, v in masked_flag_vc.items()},
        "synthetic_flag_counts": {str(k): int(v) for k, v in syn_vc.items()},
        "mapping_status_counts": {str(k): int(v) for k, v in df["mapping_status"].value_counts(dropna=False).items()},
        "orthogonal_bloodline_x_real_post_date_table": cross_dict,
        "2026_by_bloodline_detail": m26_by_blood,
        "2026_online_all_origin_total_rows": int(len(online_2026)),
        "2026_online_distinct_reporting_city_ids": int(online_2026["reporting_city_id"].dropna().astype(str).nunique()),
        "reply_updates_check": ru_info,
        "traceability_files": trace_info,
        "source_members_traceability": sm_cov,
        "date_consistency": {
            "post_date_nonnull_iso_rate_pct": round(100.0 * float(pd_ok.mean()), 3),
            "post_date_min": str(df.loc[pd_ok, "post_date"].astype(str).str[:10].min()) if pd_ok.any() else None,
            "post_date_max": str(df.loc[pd_ok, "post_date"].astype(str).str[:10].max()) if pd_ok.any() else None,
            "future_post_date_gt_2026_12_26_rows": int((pd_str > today_bj).sum() - (~pd_str.str.match(r"^\d{4}", na=False) & (pd_str > today_bj)).sum()),
            "future_date_upper_bound_bj": today_bj,
            "date_bucket_counts": {str(k): int(v) for k, v in df["date_bucket"].value_counts().items()},
            "future_or_1900_rows_by_bloodline": df[df["date_bucket"].isin([fut_bucket_name, "异常早期日期(<1900)", "异常早期日期(1900-1999待查)"])]["bloodline"].value_counts().to_dict(),
            "reply_date_before_post_date_rows": int(len(neg_reply_interval)),
            "reply_date_before_post_date_pct_of_all": round(100.0 * len(neg_reply_interval) / max(1, n), 4),
            "reply_before_post_rows_by_bloodline": neg_reply_interval["bloodline"].value_counts().to_dict() if len(neg_reply_interval) else {},
            "response_efficiency_negative_rows": eff_neg,
            "response_efficiency_gt_3650_days_rows": eff_gt3650,
            "response_efficiency_status_counts": {str(k): int(v) for k, v in df["response_efficiency_status"].value_counts(dropna=False).items()},
        },
        "content_quality": {
            "body_ge_10char_pct": round(100.0 * float((blen >= 10).mean()), 3),
            "body_mean_chars": round(float(blen.mean()), 2),
            "body_lt_4char_rows": int((blen < 4).sum()),
            "title_nonempty_pct": round(100.0 * float((tlen > 0).mean()), 3),
            "reply_body_nonempty_pct": round(100.0 * float((rblen > 0).mean()), 3),
            "reply_body_nonempty_rows": int((rblen > 0).sum()),
            "reply_date_nonempty_rows": int(rd_ok.sum()),
            "reply_date_rate_pct": round(100.0 * float(rd_ok.mean()), 2),
            "body_low_info_after_redaction_flag_rows": low_info_flag_n,
            "dept_nonempty_pct": round(100.0 * float(df["department_masked"].fillna("").astype(str).str.strip().str.len().gt(0).mean()), 3),
        },
        "pii_residual_regex_scan_server_side": pii_res,
        "pipeline_chain_coverage": {
            "已实现自动化环节": [
                "采集单实例限速12.65s与robots fail-closed、TLS verify（在线采集器）",
                "脱敏与隐私规则门禁（p92_message_collector._redact_fields，privacy_rules.yaml，残留隔离标记）",
                "垃圾/低信息量与无日期过滤（in_clean_candidates门禁与body_low_info_after_redaction标记）",
                "技术去重与桥表（content_date_hash/content_hash/identity_key + cross_source_dedupe_bridge + all_source_members）",
                "城市归属检查与mapping_status分类（MATCHED_289_REPORT_CITY等，未强行挂接）",
                "待分类队列与58列输入契约批次（phase10_input批次 + batch_reader断点跳过）",
                "分类结果质检校验器（phase10_writeback_validator，仅允许AI_LABELED_PENDING_QC）",
                "统计重算与候选发布包隔离验收（AutoDL隔离视图与包验收，本脚本实测）",
            ],
            "未自动执行或待外部条件的环节": [
                "DeepSeek付费API正式标注（暂停：待预算、模型版本、单价上限、数据传输批准）",
                "分类结果人工/分层抽检合格后将AI_LABELED_PENDING_QC晋升为正式标签（质检流程）",
                "腾讯云生产统计重算与热更新（前端冻结、同事8.3候选在审，必须按已确认发布安排协调执行）",
                "人民网正式授权数据入库（当前实测0条）",
            ],
        },
        "elapsed_s": round(time.time() - t0, 2),
    }
    out_p.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print("CANDIDATE_PACK_ACCEPTANCE_OK")
    print(json.dumps(out, ensure_ascii=False))


if __name__ == "__main__":
    main()
