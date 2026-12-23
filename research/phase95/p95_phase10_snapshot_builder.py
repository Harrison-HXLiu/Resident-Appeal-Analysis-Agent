"""Phase 9 final immutable snapshot & Phase 10 input contract builder (OFFLINE ONLY, ZERO network, ZERO LLM API calls).

Runs on AutoDL against existing local parquet releases & SQLite crawl state.
Never writes resident text into JSON manifests; resident masked text stays only in parquet inside the controlled snapshot.
"""
from __future__ import annotations

import collections
import hashlib
import json
import os
import re
import shutil
import sqlite3
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

MUTABLE_RUNTIME_DEFAULT = Path("/root/autodl-tmp/p93_persistent/phase10_runtime")
CAND_ROOT_DEFAULT = Path("/root/autodl-tmp/p93_persistent/candidate_asset")


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def atomic_write_text(p: Path, text: str) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(p.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(str(tmp), str(p))


def compute_input_content_hash(title_masked: str | None, content_masked: str | None) -> str:
    t = title_masked or ""
    b = content_masked or ""
    return sha256_bytes(f"{t}\n{b}".encode("utf-8"))


def parse_taxonomy_labels(yaml_path: Path) -> dict:
    d = yaml.safe_load(Path(yaml_path).read_text(encoding="utf-8"))
    l1_names: dict[str, str] = {}
    l2_to_l1: dict[str, str] = {}
    l2_names: dict[str, str] = {}
    for item in d.get("labels") or []:
        lid = str(item["label_id"])
        if lid.endswith("_l1"):
            lid = lid[:-3]
        l1_names[lid] = item.get("name") or ""
        for s in item.get("secondary") or []:
            tid = str(s["l2_id"])
            if tid == "T149":
                continue
            l2_to_l1[tid] = lid
            l2_names[tid] = s.get("l2_name") or ""
    l1_ids = sorted(l1_names.keys())
    l2_ids = sorted(l2_to_l1.keys())
    assert len(l1_ids) == 18 and l1_ids == [f"L{i:02d}" for i in range(1, 19)], f"unexpected L1 set {l1_ids}"
    assert len(l2_ids) == 158, f"expected active 158 L2, got {len(l2_ids)}"
    for bad in ("T149", "T022", "T028"):
        assert bad not in l2_to_l1, f"forbidden/inactive L2 {bad} present"
    assert "T161" in l2_to_l1 and l2_to_l1["T161"] == "L08", "T161 must belong to L08"
    return {
        "version": d.get("taxonomy_version") or "rads-taxonomy-v0.2-l2-confirmed",
        "source_taxonomy_sha256": sha256_file(Path(yaml_path)),
        "l1_ids": l1_ids,
        "l1_names": {k: l1_names[k] for k in l1_ids},
        "l2_active_count": len(l2_ids),
        "l2_active_ids": l2_ids,
        "l2_to_l1": {k: l2_to_l1[k] for k in l2_ids},
        "l2_names": {k: l2_names[k] for k in l2_ids},
    }


def classify_cohort_and_lineage(row: dict) -> tuple[str, str]:
    dso = str(row.get("dataset_origin") or "")
    if dso == "online_public_message_p92":
        return "autocollected_new_canonical", "online_autocollected_p92"
    if "pass3" in dso.lower():
        return "historical_unlabeled_canonical", "pass3_date_recovery_increment"
    return "historical_unlabeled_canonical", "quality_v2_baseline_historical"


def iter_candidate_records(canon_parquet: Path, batch_rows: int = 5000):
    pf = pq.ParquetFile(str(canon_parquet))
    for rb in pf.iter_batches(batch_size=batch_rows):
        for r in rb.to_pylist():
            yield r


def build_phase10_batch_shards(canon_parquet: Path, phase10_dir: Path, batch_size: int = 100, groups_per_shard: int = 50,
                               exclude_record_ids: set | None = None) -> tuple[list[dict], dict]:
    """Write deterministic shards where each row group IS exactly one logical batch (default 100 rows)."""
    excl = exclude_record_ids or set()
    shards_dir = phase10_dir / "shards"
    shards_dir.mkdir(parents=True, exist_ok=True)
    records = []
    for r in iter_candidate_records(canon_parquet):
        if r["record_id"] in excl:
            continue
        cohort, lineage = classify_cohort_and_lineage(r)
        t_m = r.get("title_masked") or ""
        b_m = r.get("content_masked") or ""
        records.append({
            "record_id": r["record_id"],
            "message_id": r.get("message_id"),
            "external_id": r.get("external_id"),
            "post_date": r.get("post_date"),
            "province": r.get("province"),
            "city": r.get("city"),
            "reporting_city_id": r.get("reporting_city_id"),
            "title_masked": t_m,
            "content_masked": b_m,
            "input_content_hash": compute_input_content_hash(t_m, b_m),
            "phase10_cohort": cohort,
            "increment_lineage": lineage,
        })
    # Deterministic order: autocollected_new first, then historical_unlabeled; then record_id ascending
    cohort_rank = {"autocollected_new_canonical": 0, "historical_unlabeled_canonical": 1}
    records.sort(key=lambda x: (cohort_rank.get(x["phase10_cohort"], 9), x["record_id"]))

    schema = pa.schema([
        ("record_id", pa.string()), ("message_id", pa.string()), ("external_id", pa.string()),
        ("post_date", pa.string()), ("province", pa.string()), ("city", pa.string()),
        ("reporting_city_id", pa.string()), ("title_masked", pa.string()), ("content_masked", pa.string()),
        ("input_content_hash", pa.string()), ("phase10_cohort", pa.string()), ("increment_lineage", pa.string()),
    ])

    batch_entries = []
    stats = {
        "total_rows": len(records),
        "cohort_counts": dict(collections.Counter(r["phase10_cohort"] for r in records)),
        "increment_lineage_counts": dict(collections.Counter(r["increment_lineage"] for r in records)),
    }
    rid_sorted = sorted(r["record_id"] for r in records)
    stats["sorted_canonical_record_ids_sha256"] = sha256_bytes("\n".join(rid_sorted).encode("utf-8"))

    # Cohort boundary batch index (for autocollected_new contiguous prefix)
    autocollected_n = sum(1 for r in records if r["phase10_cohort"] == "autocollected_new_canonical")
    total_batches = (len(records) + batch_size - 1) // batch_size
    auto_batches_ceil = (autocollected_n + batch_size - 1) // batch_size
    stats["autocollected_prefix_batch_range"] = [f"b_{i:06d}" for i in (0, max(0, auto_batches_ceil - 1))] if autocollected_n > 0 else []
    stats["historical_tail_batch_range"] = [f"b_{auto_batches_ceil:06d}", f"b_{total_batches - 1:06d}"] if total_batches > auto_batches_ceil else []

    global_offset = 0
    shard_idx = 0
    writer = None
    current_shard_rel = None
    rg_in_shard = 0
    try:
        for start in range(0, len(records), batch_size):
            chunk = records[start:start + batch_size]
            if writer is None or rg_in_shard >= groups_per_shard:
                if writer is not None:
                    writer.close()
                    writer = None
                shard_name = f"shard_{shard_idx:05d}.parquet"
                current_shard_rel = f"phase10_input/shards/{shard_name}"
                writer = pq.ParquetWriter(str(shards_dir / shard_name), schema, compression="zstd")
                shard_idx += 1
                rg_in_shard = 0
            tbl = pa.Table.from_pylist(chunk, schema=schema)
            writer.write_table(tbl, row_group_size=len(chunk))
            rids_str = "\n".join(r["record_id"] for r in chunk)
            cc = dict(collections.Counter(r["phase10_cohort"] for r in chunk))
            batch_entries.append({
                "batch_id": f"b_{len(batch_entries):06d}",
                "shard_rel_path": current_shard_rel,
                "row_group_index": rg_in_shard,
                "global_row_offset": global_offset,
                "row_count": len(chunk),
                "record_ids_sha256": sha256_bytes(rids_str.encode("utf-8")),
                "first_record_id": chunk[0]["record_id"],
                "last_record_id": chunk[-1]["record_id"],
                "cohort_counts": cc,
            })
            rg_in_shard += 1
            global_offset += len(chunk)
    finally:
        if writer is not None:
            writer.close()

    # Write batch index JSONL + shard sha256 map
    bi_path = phase10_dir / "batch_index.jsonl"
    atomic_write_text(bi_path, "\n".join(json.dumps(e, ensure_ascii=False) for e in batch_entries) + ("\n" if batch_entries else ""))
    shard_hashes = {}
    for fp in sorted(shards_dir.glob("*.parquet")):
        shard_hashes[f"phase10_input/shards/{fp.name}"] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size, "row_groups": pq.ParquetFile(str(fp)).num_row_groups}
    stats["shard_file_count"] = len(shard_hashes)
    stats["logical_batch_count"] = len(batch_entries)
    stats["batch_index_sha256"] = sha256_file(bi_path)
    stats["excluded_input_rows_count"] = len(excl)
    return batch_entries, {"summary": stats, "shard_hashes": shard_hashes}


COL_DESC_CN = {
    "schema_version": "统一候选规范 schema 版本",
    "record_id": "规范记录唯一主键（跨来源去重后保留的唯一 canonical 记录标识）",
    "message_id": "消息编号/外部稳定消息 ID（历史/在线来源各自体系，配合 record_id 使用）",
    "identity_key": "基础身份键哈希（item 有独立详情 URL 时为规范化链接哈希，否则为 content_date_hash 内容日期哈希）",
    "identity_key_type": "identity_key 生成方式标识（如 link / content_date_sha256）",
    "content_date_hash": "内容+标题+发布日期哈希 v2（用于与 4,582,548 历史身份索引去重）",
    "content_hash": "阶段一综合内容哈希（标题/正文/回复/部门/日期/类别组合）",
    "norm_body_hash": "正文规范化哈希（NFKC 去标点后长度 >=40 才生成，短文本为 None，规则已冻结不改）",
    "source_channel": "语料来源渠道（如人民网/地方政务公开信箱/在线公开留言等）",
    "source_group": "来源分组（便于分渠道质量统计）",
    "source_id": "来源标识（平台/站点粒度）",
    "platform_id": "平台域名或平台标识",
    "msg_source_key": "采集源配置键（msg_source_cfg.source_key；非消息源恢复批次可能为特定标记）",
    "external_id": "平台外部信件/工单编号（原文标识，不含居民身份信息）",
    "source_url": "公开来源 URL（受控追溯用；外发模型前禁止直接外发追踪参数）",
    "source_file_locator": "来源文件/批次定位信息（本地恢复批次用于溯源到具体文件行）",
    "source_family": "采集适配器家族（igi/jpaas/frontmail/json_mapped/html_mapped 等）",
    "title_masked": "脱敏后标题（Phase 10 主题/性质/情感标注允许外发文本字段之一）",
    "content_masked": "脱敏后正文（Phase 10 主题/性质/情感标注允许外发文本字段之一）",
    "reply_masked": "脱敏后回复正文（无公开回复为 None；禁止混入主题标签提示词防标签泄漏；仅特定任务单独使用）",
    "title": "标准层标题镜像列（等于 title_masked，全部 text_values_are_masked=true）",
    "content": "标准层正文镜像列（等于 content_masked，全部 text_values_are_masked=true）",
    "reply": "标准层回复镜像列（等于 reply_masked，全部 text_values_are_masked=true）",
    "department_masked": "脱敏后回复/办理部门名称（无公开部门为 None）",
    "reply_unit": "回复单位镜像列（等于 department_masked）",
    "has_reply": "是否已有回复正文（布尔：reply_masked 非空才为 True，仅有回复日期不算）",
    "reply_enrichment_pending": "回复正文是否仍待后台详情补全（True 表示尚未补齐回复正文）",
    "post_date": "留言/信件发布日期 ISO YYYY-MM-DD（解析自公开时间字段，无效日期不入库）",
    "reply_date": "官方回复日期 ISO YYYY-MM-DD（无公开回复日期保持 None，不推测不伪造）",
    "first_reply_date": "首次官方回复日期镜像（当前公开数据记录的首个回复日期）",
    "response_efficiency_days": "已记录回复时间差（日历天数 = reply_date - post_date；无有效回复日期为 None，非行政办结耗时）",
    "response_efficiency_status": "回应时效状态（OK / NO_VALID_REPLY_DATE / NEGATIVE_INTERVAL 等）",
    "province": "省级行政区名称",
    "city": "归属城市名称（真实归属或原始城市名）",
    "reporting_city_id": "既定 289 报告城市代码（不属于 289 集时保持 None，绝不强行归属）",
    "mapping_status": "城市映射状态（如 CITY_NAME_KNOWN_NOT_IN_289_SET 表示已知城市名但不在 289 集内维持未映射）",
    "valid_for_city": "是否有效映射至既定 289 报告城市范围",
    "ctype_raw": "平台原始诉求类型（如投诉/咨询/建议/表扬/求助等，仅辅助参考不直接等同 nature）",
    "classification_status": "分类标注状态（快照全部固定为 PENDING_ANNOTATION）",
    "label_source": "标签来源说明（未标注待人工确认预算后调用，当前为未标注标记）",
    "statistics_eligible": "是否计入正式生产统计（快照全部固定为 False，绝不混入正式统计）",
    "dataset_origin": "数据集来源 lineage（online_public_message_p92 表示在线自动采集新增；含 pass3 为日期恢复增量；其余为 V2 基线等）",
    "in_historical": "是否属于历史语料标识（规范清洁候选全部为 False）",
    "is_canonical_in_unified": "是否统一规范唯一代表行（快照 canonical 表全部为 True）",
    "text_values_are_masked": "文本值是否全部经过脱敏（True；但仍须遵守外发前二次隐私扫描门禁）",
    "masked_text_rule_version": "脱敏规则版本号",
    "synthetic": "是否合成数据（全部 False，无模拟数据）",
    "topic_l1": "主题一级标签占位（当前全为 None，待 Phase 10 标注）",
    "topic_l2": "主题二级标签占位（当前全为 None，待 Phase 10 标注）",
    "nature": "诉求性质属性占位（当前全为 None，待 Phase 10 标注；取值域见四维属性说明）",
    "sentiment": "情感倾向属性占位（当前全为 None，待 Phase 10 标注；取值域见四维属性说明）",
    "response_mode": "回应方式属性占位（当前全为 None；仅样本研究基础，默认不开启批量标注）",
    "nature_label_status": "诉求性质标注状态（PENDING_ANNOTATION）",
    "sentiment_label_status": "情感标注状态（PENDING_ANNOTATION）",
    "response_mode_label_status": "回应方式标注状态（样本研究未标注标记）",
    "batch_id": "写入该规范行的构建/导入批次标识",
    "imported_at": "进入该规范快照构建的 UTC 时间戳",
    "body_low_info_after_redaction": "脱敏后正文低信息量标记（质量审计辅助列）",
}


FOUR_DIM_SPEC = {
    "nature": {
        "kind": "llm_categorical_attribute", "current_value_all_null": True, "status_field": "nature_label_status",
        "allowed_values": ["投诉", "咨询", "建议", "举报", "求助", "表扬", "其他", "未知"],
        "note": "平台原始 ctype_raw 仅辅助参考不直接等同 nature；在默认 Phase 10 标注任务中输出",
    },
    "sentiment": {
        "kind": "llm_categorical_attribute", "current_value_all_null": True, "status_field": "sentiment_label_status",
        "allowed_values": ["负面", "中性", "正面", "混合", "未知"],
        "note": "独立判情感，禁止把投诉类别直接等同负面；在默认 Phase 10 标注任务中输出",
    },
    "response_efficiency": {
        "kind": "deterministic_derived_no_llm_needed", "status_field": "response_efficiency_status",
        "value_fields": ["response_efficiency_days", "response_efficiency_status"],
        "formula": "reply_date - post_date（日历天数）；负值置 null 并标 NEGATIVE_INTERVAL/负值状态；缺失回复日期保持 null；称『已记录回复时间差』非行政办结耗时",
        "note": "已在统一数据集构建中确定性计算，Phase 10 不需要为 response_efficiency 调用 DeepSeek",
    },
    "response_mode": {
        "kind": "multilabel_llm_research_only_default_disabled", "current_value_all_null": True,
        "status_field": "response_mode_label_status",
        "allowed_multilabel_values": ["政策解释", "办理说明", "承诺措施", "调查核实", "已采取措施", "转交处理", "不适用", "其他", "未知"],
        "caution": "AI-AI 单遍重测集合完全一致率约 47%，仅有样本研究基础；不在默认 Phase 10 写回契约中启用，且禁止把 reply_masked 混入主题标签提示词",
    },
}


def build_full_snapshot(work: Path, cand_root: Path, out_parent: Path, taxonomy_yaml: Path,
                        validator_module_path: Path, mutable_runtime_root: Path | None = None,
                        release_dir_override: Path | None = None) -> dict:
    """Build immutable snapshot on AutoDL. Zero network I/O; never calls any external API."""
    import shutil as _sh
    free_b = _sh.disk_usage(str(out_parent)).free
    if free_b < 10 * 1024**3:
        raise RuntimeError(f"DISK_FREE_BELOW_10GIB_ABORT_SNAPSHOT: free_gib={free_b/1024**3:.2f}")

    t0 = time.time()
    now_ts = time.time()
    tag = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(now_ts))
    snap_root = out_parent / f"phase9_final_snapshot_{tag}"
    snap_root.mkdir(parents=True, exist_ok=False)
    data_dir = snap_root / "data"
    data_dir.mkdir()

    man_latest = cand_root / "MANIFEST_LATEST.json"
    m_latest_doc = json.loads(man_latest.read_text(encoding="utf-8"))
    rel_dir = Path(release_dir_override) if release_dir_override is not None else Path(m_latest_doc["release_dir"])
    rel_man_p = rel_dir / "UNIFIED_DATASET_MANIFEST.json"
    m = json.loads(rel_man_p.read_text(encoding="utf-8")) if rel_man_p.is_file() else m_latest_doc
    src_parquets = [
        "canonical_candidates_latest.parquet",
        "all_source_members_latest.parquet",
        "cross_source_dedupe_bridge_latest.parquet",
        "quality_quarantined_latest.parquet",
        "reply_updates_latest.parquet",
    ]
    copied_files = {}
    for fn in src_parquets:
        src = rel_dir / fn
        if src.is_file():
            dst = data_dir / fn
            _sh.copy2(str(src), str(dst))
            copied_files[f"data/{fn}"] = {"sha256": sha256_file(dst), "rows": pq.read_metadata(str(dst)).num_rows, "bytes": dst.stat().st_size}

    # Reply version state snapshot (metadata only, no resident text)
    db_ro = sqlite3.connect(f"file:{work}/crawl_state.sqlite?mode=ro", uri=True, timeout=60)
    rr_rows = db_ro.execute(
        "SELECT record_id, COALESCE(check_count,0), COALESCE(reply_version_no,0), COALESCE(last_refresh_epoch,0), COALESCE(last_check_epoch,0), COALESCE(next_due_epoch,0), COALESCE(last_reply_change_epoch,0) FROM msg_reply_refresh_state"
    ).fetchall()
    rr_schema = pa.schema([
        ("record_id", pa.string()), ("check_count", pa.int64()), ("reply_version_no", pa.int64()),
        ("last_refresh_epoch", pa.float64()), ("last_check_epoch", pa.float64()),
        ("next_due_epoch", pa.float64()), ("last_reply_change_epoch", pa.float64()),
    ])
    rr_table = pa.Table.from_pylist([
        {"record_id": r[0], "check_count": int(r[1]), "reply_version_no": int(r[2]), "last_refresh_epoch": float(r[3]),
         "last_check_epoch": float(r[4]), "next_due_epoch": float(r[5]), "last_reply_change_epoch": float(r[6])}
        for r in rr_rows
    ], schema=rr_schema) if rr_rows else pa.Table.from_arrays([[] for _ in rr_schema.names], schema=rr_schema)
    rr_p = data_dir / "reply_version_state_snapshot.parquet"
    pq.write_table(rr_table, str(rr_p), compression="zstd")
    copied_files["data/reply_version_state_snapshot.parquet"] = {
        "sha256": sha256_file(rr_p), "rows": len(rr_rows), "bytes": rr_p.stat().st_size,
        "records_with_version_updates": sum(1 for r in rr_rows if r[2] > 0),
        "records_with_actual_refresh_checks": sum(1 for r in rr_rows if r[1] > 0),
    }

    # Quality stats from canonical parquet (streaming) + SQLite counters
    canon_p = data_dir / "canonical_candidates_latest.parquet"
    c_schema = pq.read_schema(str(canon_p))
    c_cols = list(c_schema.names)
    assert set(c_cols) == set(COL_DESC_CN.keys()), f"58-col description mismatch missing={set(c_cols)-set(COL_DESC_CN.keys())} extra={set(COL_DESC_CN.keys())-set(c_cols)}"
    assert len(c_cols) == 58

    # Residual PII precheck regexes on masked text (offline, never outputs matched text)
    re_mobile = re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)")
    re_idcard = re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)")
    re_email = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")

    cids = []
    origin_cnt = collections.Counter()
    map_cnt = collections.Counter()
    prov_set = set()
    city289_set = set()
    n_reply_body = 0
    n_triplet = 0
    mobile_hold = idcard_hold = email_hold = 0
    privacy_hold_ids = set()
    for r in iter_candidate_records(canon_p):
        rid = r["record_id"]
        cids.append(rid)
        origin_cnt[str(r.get("dataset_origin"))] += 1
        map_cnt[str(r.get("mapping_status"))] += 1
        prov_set.add(r.get("province"))
        if r.get("reporting_city_id"):
            city289_set.add(str(r["reporting_city_id"]))
        if r.get("has_reply") and r.get("reply_masked"):
            n_reply_body += 1
            if r.get("reply_date") and r.get("department_masked"):
                n_triplet += 1
        t = (r.get("title_masked") or "") + " " + (r.get("content_masked") or "")
        hm = bool(re_mobile.search(t))
        hi = bool(re_idcard.search(t))
        he = bool(re_email.search(t))
        if hm:
            mobile_hold += 1
        if hi:
            idcard_hold += 1
        if he:
            email_hold += 1
        if hm or hi or he:
            privacy_hold_ids.add(rid)

    total_canon = len(cids)
    assert total_canon == len(set(cids)), "canonical record_id not unique"
    sorted_cids = sorted(cids)
    sorted_cids_sha = sha256_bytes("\n".join(sorted_cids).encode("utf-8"))

    # Write privacy hold list inside snapshot (record_ids ONLY, zero text)
    phase10_dir = snap_root / "phase10_input"
    phase10_dir.mkdir()
    ph_p = phase10_dir / "PRIVACY_HOLD_RECORD_IDS.json"
    atomic_write_text(ph_p, json.dumps({
        "count": len(privacy_hold_ids),
        "record_ids": sorted(privacy_hold_ids),
        "note": "离线正则预检命中疑似手机号/身份证/邮箱的 record_id 列表（不存任何匹配串或正文）；Phase 10 外发时必须跳过这些 record_id 并再次做 privacy scan_text",
    }, ensure_ascii=False))

    # Build Phase 10 clean-to-send input shards excluding privacy-hold rows
    batch_entries, shard_info = build_phase10_batch_shards(canon_p, phase10_dir, batch_size=100, groups_per_shard=50, exclude_record_ids=privacy_hold_ids)

    tax = parse_taxonomy_labels(taxonomy_yaml)
    tax_compact = {k: tax[k] for k in ("version", "source_taxonomy_sha256", "l1_ids", "l1_names", "l2_active_count", "l2_active_ids", "l2_to_l1", "l2_names")}
    atomic_write_text(phase10_dir / "taxonomy_active_labels.json", json.dumps(tax_compact, ensure_ascii=False, indent=2))

    # Copy pure-stdlib validator and offline batch reader into snapshot phase10_input/
    validator_dest = phase10_dir / "phase10_writeback_validator.py"
    _sh.copyfile(str(validator_module_path), str(validator_dest))
    reader_src = Path(validator_module_path).parent / "phase10_batch_reader.py"
    if reader_src.is_file():
        _sh.copyfile(str(reader_src), str(phase10_dir / "phase10_batch_reader.py"))

    # Mutable runtime root (separate from immutable snapshot!) - per-snapshot dedicated fresh runtime dir
    rt_base = mutable_runtime_root or MUTABLE_RUNTIME_DEFAULT
    runtime_dir = rt_base / snap_root.name
    runtime_dir.mkdir(parents=True, exist_ok=False)
    for sub in ("writeback", "retry_pending", "retry_resolved", "quarantine_schema_fail", "state"):
        (runtime_dir / sub).mkdir()
    # Writeback must start completely empty (no model calls made, no labels written)
    wb_files_now = list((runtime_dir / "writeback").iterdir())
    assert len(wb_files_now) == 0

    # Unconsumed incremental batches info from cand_root (rolling interface snapshot of unconsumed batch names)
    inc_dir = cand_root / "incremental_batches"
    cons_state_p = cand_root / "state" / "consumed_increment_batches.json"
    cons_files = []
    for sp_cand in (cons_state_p, cand_root / "incremental_consumption_state.json"):
        if sp_cand.is_file():
            try:
                cst = json.loads(sp_cand.read_text(encoding="utf-8"))
                cons_files = list(cst.get("consumed") or cst.get("consumed_files") or [])
                break
            except Exception:
                pass
    if isinstance(cons_files, dict):
        cons_set = set(cons_files.keys())
    else:
        cons_set = set(cons_files)
    all_inc_files = sorted(p.name for p in inc_dir.glob("*.parquet")) if inc_dir.is_dir() else []
    unconsumed_files = [f for f in all_inc_files if f not in cons_set]
    unconsumed_new = [f for f in unconsumed_files if "reply_update" not in f.lower()]
    unconsumed_reply = [f for f in unconsumed_files if "reply_update" in f.lower()]

    # QUALITY_STATS.json (no resident text)
    sqlite_src_status = dict(db_ro.execute("SELECT status, COUNT(*) FROM msg_source_cfg GROUP BY status").fetchall())
    p95_enrolled = [list(r) for r in db_ro.execute("SELECT source_key, city_name, province, family, clean_rows FROM p95_source_candidates WHERE status='VERIFIED_ENROLLED' ORDER BY enrolled_epoch").fetchall()] if db_ro.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='p95_source_candidates'").fetchone() else []
    pii_quar_online = db_ro.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=0 AND candidate_tier='PII_RESIDUAL_QUARANTINE'").fetchone()[0]
    online_clean_db = db_ro.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0").fetchone()[0]
    db_ro.close()

    quality_stats = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "canonical_unique_rows": total_canon,
        "canonical_record_ids_unique": len(set(cids)),
        "retained_source_members_rows": copied_files.get("data/all_source_members_latest.parquet", {}).get("rows"),
        "bridge_rows": copied_files.get("data/cross_source_dedupe_bridge_latest.parquet", {}).get("rows"),
        "quality_quarantined_rows": copied_files.get("data/quality_quarantined_latest.parquet", {}).get("rows"),
        "reply_updates_snapshot_rows": copied_files.get("data/reply_updates_latest.parquet", {}).get("rows"),
        "canonical_dataset_origin_counts": dict(origin_cnt),
        "canonical_mapping_status_counts": dict(map_cnt),
        "canonical_distinct_289_reporting_city_ids": len(city289_set),
        "canonical_province_count": len(prov_set - {None, ""}),
        "canonical_with_reply_body_count": n_reply_body,
        "canonical_with_reply_body_rate_pct": round(n_reply_body * 100.0 / max(1, total_canon), 2),
        "canonical_reply_triplet_complete_count": n_triplet,
        "canonical_reply_triplet_complete_rate_pct": round(n_triplet * 100.0 / max(1, total_canon), 2),
        "v2_baseline_canonical_preserved": (m.get("net_change_relative_to_quality_v2_canonical_baseline") or {}).get("v2_canonical_preserved_count"),
        "v2_baseline_lost": (m.get("net_change_relative_to_quality_v2_canonical_baseline") or {}).get("v2_canonical_lost_count"),
        "production_identity_rows_declared": 4582548,
        "production_sixdim_base_version": "CITY-MASTER-V1-2f1ffdd041fe",
        "production_sixdim_v8_gaps": {"city_size_group_4": 42, "gdp_per_capita_yuan": 15, "urban_income_yuan": 16, "industry_structure_group": 16, "population_structure_group": 178},
        "online_msg_records_clean_nonhist_count_at_snapshot": online_clean_db,
        "online_pii_residual_quarantined_nonclean_count": pii_quar_online,
        "p95_verified_enrolled_sources_count": len(p95_enrolled),
        "p95_verified_enrolled_sources": p95_enrolled,
        "msg_source_cfg_status_counts": sqlite_src_status,
        "phase10_privacy_precheck_counts": {"mobile_pattern_rows": mobile_hold, "idcard_pattern_rows": idcard_hold, "email_pattern_rows": email_hold, "union_privacy_hold_rows_excluded_from_phase10_batches": len(privacy_hold_ids)},
        "phase10_batch_rows_equation": {"canonical_total": total_canon, "excluded_privacy_hold": len(privacy_hold_ids), "in_phase10_batches": shard_info["summary"]["total_rows"], "verified": total_canon - len(privacy_hold_ids) == shard_info["summary"]["total_rows"]},
        "unconsumed_incremental_batches_at_snapshot": {"unconsumed_canonical_new_files_count": len(unconsumed_new), "unconsumed_reply_update_files_count": len(unconsumed_reply), "note": "未消费滚动增量文件在快照时点的即时数量；后台会继续滚动产生新批次，Phase 10 通过滚动接口实时读取，不受固定 500 批上限误删"},
    }
    atomic_write_text(snap_root / "QUALITY_STATS.json", json.dumps(quality_stats, ensure_ascii=False, indent=2))

    # DATA_DICTIONARY.json
    fields_info = []
    for fld in c_schema:
        fields_info.append({"name": fld.name, "arrow_type": str(fld.type), "nullable": fld.nullable, "description_cn": COL_DESC_CN[fld.name]})
    dd = {
        "canonical_schema_version": "exact_v2_58_columns",
        "canonical_columns_count": len(fields_info),
        "canonical_columns": fields_info,
        "primary_join_key": "record_id",
        "identity_and_hash_rules": {
            "record_id": "规范唯一主键，跨来源桥接后 canonical 表内唯一",
            "identity_key_type": "link（有 item 级独立详情 URL 时 sha256('link|'+normalize_link(detail_url))）或 content_date_sha256（无独立详情 URL 时按标题+正文+日期哈希）",
            "content_date_hash": "标题+正文+发布日期规范化哈希，用于与 4,582,548 历史身份索引比对去重",
            "norm_body_hash": "NFKC 去标点长度 >=40 才生成，短文本保持 None（规则冻结不改）",
            "input_content_hash_phase10": "sha256( (title_masked or '') + '\\n' + (content_masked or '') ) UTF-8 十六进制 64 字符；用于 Phase 10 幂等键与回写一致性校验",
        },
        "four_dimensional_attributes_pending_fields": FOUR_DIM_SPEC,
        "text_masking_and_privacy_note": "全部 text_values_are_masked=True，title/content/reply 三列为 *_masked 镜像；发布/外发必须去除不必要 PII，Phase 10 外发前仍需二次 privacy scan_text 并排除 PRIVACY_HOLD_RECORD_IDS.json 中记录",
        "pass3_jingzhou_rule": "Pass 3 荆州恢复记录经核实不属于既定 289 报告城市集时保持 city='荆州市'、reporting_city_id=None、mapping_status='CITY_NAME_KNOWN_NOT_IN_289_SET'，绝不强行归属",
    }
    atomic_write_text(snap_root / "DATA_DICTIONARY.json", json.dumps(dd, ensure_ascii=False, indent=2))

    # Snapshot meta
    snap_meta = {
        "snapshot_name": snap_root.name, "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "immutable_frozen": True, "network_io_performed": False, "deepseek_or_llm_api_calls_made": 0, "model_training_started": False,
        "production_statistics_inclusion": False,
        "source_unified_release_dir": str(rel_dir), "source_manifest_built_at_utc": m.get("built_at_utc"),
        "canonical_rows": total_canon,
        "phase10_runtime_mutable_dir_remote": str(runtime_dir),
    }
    atomic_write_text(snap_root / "snapshot_meta.json", json.dumps(snap_meta, ensure_ascii=False, indent=2))

    # Writeback JSON Schema (documentation + jsonschema-compatible subset; pure validator is authoritative)
    wb_record_schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "additionalProperties": False,
        "required": [
            "record_id", "input_content_hash", "prompt_version", "model_name", "taxonomy_version",
            "primary_l1_id", "primary_l2_id", "secondary_l2", "nature", "sentiment", "classification_status", "labeled_at_utc",
        ],
        "properties": {
            "record_id": {"type": "string", "minLength": 1},
            "input_content_hash": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
            "prompt_version": {"type": "string", "minLength": 1},
            "model_name": {"type": "string", "minLength": 1},
            "taxonomy_version": {"type": "string", "const": "rads-taxonomy-v0.2-l2-confirmed"},
            "primary_l1_id": {"type": "string", "pattern": "^L(0[1-9]|1[0-8])$"},
            "primary_l2_id": {"type": ["string", "null"], "pattern": "^T(?!149$)(?!022$)(?!028$)\\d{3}$"},
            "secondary_l2": {"type": "array", "items": {"type": "object", "required": ["l2_id", "score"], "properties": {"l2_id": {"type": "string", "pattern": "^T\\d{3}$"}, "score": {"type": "number", "minimum": 0.0, "maximum": 1.0}}}},
            "nature": {"type": "string", "enum": FOUR_DIM_SPEC["nature"]["allowed_values"]},
            "sentiment": {"type": "string", "enum": FOUR_DIM_SPEC["sentiment"]["allowed_values"]},
            "classification_status": {"type": "string", "const": "AI_LABELED_PENDING_QC"},
            "labeled_at_utc": {"type": "string", "minLength": 10},
            "prompt_tokens": {"type": "integer", "minimum": 0},
            "completion_tokens": {"type": "integer", "minimum": 0},
            "estimated_cost_yuan": {"type": "number", "minimum": 0},
            "latency_ms": {"type": "integer", "minimum": 0},
        },
    }

    retry_item_schema = {
        "type": "object", "required": ["batch_id", "record_id", "input_content_hash", "attempt_no", "error_class", "next_retry_after_epoch"],
        "properties": {
            "batch_id": {"type": "string"}, "record_id": {"type": "string"}, "input_content_hash": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
            "attempt_no": {"type": "integer", "minimum": 1, "maximum": 3}, "error_class": {"type": "string", "enum": ["NETWORK_OR_HTTP_ERROR", "RATE_LIMIT_OR_BUDGET_HOLD", "JSON_PARSE_ERROR", "SCHEMA_OR_TAXONOMY_INVALID", "OTHER"]},
            "last_error_code": {"type": ["string", "integer", "null"]}, "next_retry_after_epoch": {"type": "number"}, "updated_at_utc": {"type": "string"},
        },
    }

    phase10_manifest = {
        "manifest_version": "rads-phase10-input-manifest-v1",
        "status": "PREPARED_ONLY_PHASE10_NOT_STARTED_NO_DEEPSEEK_CALLS_NO_TRAINING",
        "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "immutable_snapshot_root_remote": str(snap_root),
        "mutable_runtime_root_remote": str(runtime_dir),
        "immutability_rule": "快照目录已 chmod 只读(文件0444/目录0555)并附 SHA256SUMS.json 与 verify_snapshot.py；Phase 10 程序严禁向快照目录写任何文件，回写/重试/状态一律只写入 mutable_runtime_root_remote 下的对应子目录",
        "read_entry_points": {
            "canonical_full_58col_parquet": "data/canonical_candidates_latest.parquet",
            "all_source_members_parquet": "data/all_source_members_latest.parquet",
            "dedupe_bridge_parquet": "data/cross_source_dedupe_bridge_latest.parquet",
            "quality_quarantine_parquet": "data/quality_quarantined_latest.parquet",
            "reply_updates_snapshot_parquet": "data/reply_updates_latest.parquet",
            "reply_version_state_snapshot_parquet": "data/reply_version_state_snapshot.parquet",
            "phase10_llm_input_shards_dir": "phase10_input/shards/",
            "phase10_batch_index_jsonl": "phase10_input/batch_index.jsonl",
            "taxonomy_active_labels_json": "phase10_input/taxonomy_active_labels.json",
            "reference_validator_py": "phase10_input/phase10_writeback_validator.py",
            "offline_batch_resume_reader_py": "phase10_input/phase10_batch_reader.py（纯离线读取，含 iter_pending_batches(snapshot_root, runtime_dir, prompt_version, model_name) 自动跳过 writeback 已完成幂等键；本身不含任何网络或 LLM 调用代码）",
            "privacy_hold_record_ids_json": "phase10_input/PRIVACY_HOLD_RECORD_IDS.json",
            "data_dictionary_json": "DATA_DICTIONARY.json",
            "quality_stats_json": "QUALITY_STATS.json",
            "identity_and_hash_manifest_json": "IDENTITY_AND_HASH_MANIFEST.json",
        },
        "three_categories_explicit_separation": {
            "category_1_all_historical_unlabeled_candidates": {
                "definition": "全量历史未标注规范候选（非在线自动采集新增的规范行，含 V2 基线存量与 Pass 3 日期恢复增量，均 classification_status='PENDING_ANNOTATION'）",
                "filter_rule": "在批次 parquet 上 phase10_cohort == 'historical_unlabeled_canonical'；细分 lineage 用 increment_lineage in ('quality_v2_baseline_historical','pass3_date_recovery_increment')",
                "batch_id_range_in_batch_index": shard_info["summary"]["historical_tail_batch_range"],
                "canonical_rows_total_in_snapshot": shard_info["summary"]["cohort_counts"].get("historical_unlabeled_canonical", 0),
                "increment_lineage_breakdown_in_batches": {k: v for k, v in shard_info["summary"]["increment_lineage_counts"].items() if k != "online_autocollected_p92"},
                "note": "历史标注池 1,992,550 已完成属性标注的语料不在本快照内（本快照是统一候选 PENDING_ANNOTATION 规范集）；是否整批送 DeepSeek 需负责人预算确认",
            },
            "category_2_autocollected_new_candidates": {
                "definition": "在线自动采集新增清洁规范候选（dataset_origin='online_public_message_p92' 且经历史索引去重与 PII 脱敏门禁），确定性排在批次最前连续区间，便于 Phase 10 优先标注",
                "filter_rule": "phase10_cohort == 'autocollected_new_canonical'（即 increment_lineage == 'online_autocollected_p92'）",
                "batch_id_range_in_batch_index": shard_info["summary"]["autocollected_prefix_batch_range"],
                "canonical_rows_total_in_snapshot": shard_info["summary"]["cohort_counts"].get("autocollected_new_canonical", 0),
            },
            "category_3_existing_record_reply_update_batches": {
                "definition": "既有 canonical 记录后续补全或刷新产生的回复更新批次（是同一 record_id 的版本演进，不是新增独立留言；与新增留言严格分开计数）",
                "snapshot_reads": ["data/reply_updates_latest.parquet（当前 release 回复更新差分批次）", "data/reply_version_state_snapshot.parquet（后台回复刷新状态机 check_count / reply_version_no / last_reply_change_epoch 全量快照）"],
                "rolling_reply_update_reads": "候选资产增量目录 incremental_batches/ 下文件名含 reply_update 的批次文件（区分于 canonical_new 批次）；Phase 10 若需对更新后的回复做研究，按 record_id 关联 data/canonical_candidates_latest.parquet 获取最新脱敏 reply_masked，reply_masked 只用于回应方式研究任务、绝不混入主题标签提示词",
                "default_phase10_llm_input_inclusion": "默认不混入主题/性质/情感主标注批次；仅在回应方式研究任务单独评估与人工确认规则后按 record_id 关联使用",
            },
        },
        "input_fields": {
            "phase10_batch_parquet_schema_columns": ["record_id", "message_id", "external_id", "post_date", "province", "city", "reporting_city_id", "title_masked", "content_masked", "input_content_hash", "phase10_cohort", "increment_lineage"],
            "llm_send_fields_allowed_for_topic_nature_sentiment": ["title_masked", "content_masked"],
            "llm_send_fields_rule_for_reply_masked": "reply_masked 仅在独立的回应方式/回复上下文研究任务中单独使用，严禁混入主题标签判断提示词（防标签泄漏）",
            "context_columns_for_local_stratification_only_never_send_raw_url": ["post_date", "province", "city", "reporting_city_id"],
            "never_send_fields": ["任何未脱敏原文列（本快照 text_values_are_masked=true）", "source_url 中的查询追踪参数（批次内默认不含 source_url）", "任何个人标识字段", "department_masked / reply_masked 进主题标签提示词"],
            "idempotency_key_formula": "idempotency_key = record_id + '|' + input_content_hash + '|' + prompt_version + '|' + model_name（input_content_hash = sha256((title_masked or '')+'\\n'+(content_masked or ''))）",
        },
        "taxonomy": tax_compact,
        "taxonomy_hard_rules": [
            "L1 ID 形如 L01..L18（配置文件 label_id 后缀 _l1 需剥离）；L2 活跃 158 类，T149 已合并入 T150 不可再输出 T149，T022/T028 原始 Excel 未使用不可用；T161 社会保障卡办理与服务归属 L08",
            "primary_l2_id 为 null 仅在仅能确定一级标签时允许；非空时 primary_l2_id 必须在 l2_to_l1 中且 l2_to_l1[primary_l2_id] == primary_l1_id",
            "不设置正式三级标签；secondary_l2 默认记录多议题候选但不计入主标签占比分母（是否纳入正式统计须先经甲方口径确认）",
        ],
        "four_dimensional_attributes": FOUR_DIM_SPEC,
        "batching_and_resumable_consumption": {
            "logical_batch_size": 100, "row_groups_per_shard": 50, "sort_order": "autocollected_new_canonical (cohort_rank 0) 优先，historical_unlabeled_canonical 次之，内部按 record_id 升序确定性排序",
            "how_to_read_one_logical_batch_pyarrow": "import pyarrow.parquet as pq; tbl = pq.ParquetFile(str(snapshot_root / entry['shard_rel_path'])).read_row_group(entry['row_group_index']) —— 返回恰好 entry['row_count'] 行，且该文件 row_group 顺序与 batch_index.jsonl 一一对应",
            "batch_index_jsonl_fields": ["batch_id", "shard_rel_path", "row_group_index", "global_row_offset", "row_count", "record_ids_sha256", "first_record_id", "last_record_id", "cohort_counts"],
            "resume_algorithm": "可直接 import phase10_input/phase10_batch_reader.py 调用 iter_pending_batches(snapshot_root, runtime_dir, prompt_version, model_name)：内部只读 wb_*.jsonl 完成文件（忽略 .tmp）收集 (record_id, input_content_hash, prompt_version, model_name) 幂等键，按 batch_index.jsonl 顺序 yield (entry, 未完成行列表)；未来 Phase 10 消费程序拿到行后自行完成预算确认、隐私扫描与外部 API 调用（本准备包不含任何 API 调用代码）",
        },
        "failure_retry_contract": {
            "retry_pending_dir_remote": str(runtime_dir / "retry_pending"),
            "retry_resolved_dir_remote": str(runtime_dir / "retry_resolved"),
            "quarantine_schema_fail_dir_remote": str(runtime_dir / "quarantine_schema_fail"),
            "retry_file_naming": "<batch_id>__attempt<attempt_no>.json（UTF-8 JSON 数组，元素为 retry_item；写完 <name>.tmp 后 os.replace 原子替换）",
            "retry_item_json_schema": retry_item_schema,
            "retry_policy_rules": [
                "网络/HTTP 5xx 或超时错误：指数退避（建议 60s、300s、900s）后写 next_retry_after_epoch，最多重试 3 次（attempt_no <= 3）；429/预算熔断时不自动绕过限流，写 RATE_LIMIT_OR_BUDGET_HOLD 并暂停该批次调度等待负责人预算确认",
                "JSON 解析失败或 SCHEMA_OR_TAXONOMY_INVALID：进入有限重试（最多 2 次携带错误码修正提示重生成），仍失败写入 quarantine_schema_fail/<batch_id>_failed.jsonl（记录 record_id、错误码与失败响应哈希，不硬猜默认标签填充）",
                "重试成功后立即将成功记录写入 writeback/ 并把对应 retry 文件移入 retry_resolved/（或更新其状态），保证 retry_pending/ 只含当前待重试项",
            ],
        },
        "result_writeback_contract": {
            "writeback_dir_remote": str(runtime_dir / "writeback"),
            "writeback_files_currently_present_count": 0,
            "no_labels_written_yet": True,
            "file_naming": "wb_<batch_id>__<prompt_version>__<model_slug>.jsonl（UTF-8，每行一个 JSON 对象；完整写完后 fsync 并用 os.replace 从 .tmp 原子改名为正式文件，随后写同名 .sha256 校验文件）",
            "record_json_schema": wb_record_schema,
            "reference_validator_import_snippet": "import sys; sys.path.insert(0, '<immutable_snapshot_root>/phase10_input'); from phase10_writeback_validator import validate_record, load_l2_to_l1_map; ok, errs = validate_record(rec, l2_to_l1, expected_record_id=row['record_id'], expected_input_content_hash=row['input_content_hash'])",
            "post_validation_rules_enforced_by_reference_validator": [
                "record_id 必须属于该逻辑批次且 input_content_hash 与该批次行的 input_content_hash 完全一致",
                "L1 必须为 L01..L18；L2 非空时必须属于活跃 158 集合且父级等于 primary_l1_id（拒绝 T149/T022/T028 与跨一级错配）",
                "secondary_l2 元素 l2_id 合法不重复、score 在 [0,1]；nature/sentiment 严格枚举内",
                "classification_status 只能写 AI_LABELED_PENDING_QC（通过分层抽检/人工复核前严禁写 OK，绝不混入正式生产统计）",
                "默认契约不接受 response_mode（回应方式仅研究样本，未开启正式批量标注）",
                "幂等键 (record_id, input_content_hash, prompt_version, model_name) 去重，重复回写不产生重复标签",
            ],
        },
        "privacy_pre_send_gate": {
            "snapshot_offline_precheck_summary": quality_stats["phase10_privacy_precheck_counts"],
            "privacy_hold_record_ids_file_rel": "phase10_input/PRIVACY_HOLD_RECORD_IDS.json",
            "privacy_hold_record_ids_file_sha256": sha256_file(ph_p),
            "mandatory_pre_api_rule": "Phase 10 实际调用任何外部 API 前，必须：1) 跳过 PRIVACY_HOLD_RECORD_IDS.json 中的全部 record_id；2) 对剩余 title_masked/content_masked 再次调用项目 phase2 privacy scan_text / 残留正则检查，命中即移入隐私复核队列不外发；3) 外发审计日志只记 record_id/hash 与规则码，不记原文",
        },
        "rolling_increment_interface_after_snapshot": {
            "producer": "AutoDL 上 p93-msg-snapshot-exporter 服务每约 10 分钟自动运行 p94_unified_dataset.run_cycle 持续滚动更新 /root/autodl-tmp/p93_persistent/candidate_asset/",
            "candidate_asset_root_remote": str(cand_root),
            "unconsumed_reader_python": "import sys; sys.path.insert(0, '/ssd/rads_phase91/deep_code'); import p94_unified_dataset as U; files = U.get_unconsumed_batch_files(U.CAND_ROOT)  # 返回尚未经消费确认的全部增量批次文件名（不按 500 上限丢弃未消费批次）",
            "mark_consumed_cli_command": "/root/autodl-tmp/rads/venv/bin/python -s -X utf8 /ssd/rads_phase91/deep_code/p94_unified_dataset.py --mark-consumed <逗号分隔批次文件名> --consumer-id phase10_label_consumer_v1",
            "consumption_confirmation_rule": "只有在某 canonical_new 增量批次的所有 record_id 已完成回写（或明确入隔离台账且记录原因）后，才对该批次文件调用 --mark-consumed 确认消费；未消费批次永不因超过 500 批滚动上限被删除，历史基线+完整快照+增量台账共同支撑恢复",
            "batch_kind_separation": "canonical_new 批次（新规范组）与 reply_update 批次（既有记录回复更新）文件名与台账分账分开，严禁把回复更新计数冒充新增留言计数",
        },
        "forbidden_actions_in_phase10_prep_and_red_lines": [
            "本次准备阶段未调用任何 DeepSeek 或其他外部 LLM API、未启动批量标注、未启动模型训练（writeback/ 为空目录）",
            "未把待标注语料或 AI 标签混入正式生产统计（快照 statistics_eligible 全 False，生产 V8 与历史身份数 4,582,548 不变）",
            "所有原始语料 parquet 只保存在 AutoDL 受控持久盘快照目录，不进 GitHub；manifest 不含居民正文、手机号、身份证等敏感串或凭据",
        ],
        "snapshot_data_files": copied_files,
        "phase10_batch_summary": shard_info["summary"],
        "phase10_shard_files": shard_info["shard_hashes"],
    }
    man_p = snap_root / "PHASE10_INPUT_MANIFEST.json"
    atomic_write_text(man_p, json.dumps(phase10_manifest, ensure_ascii=False, indent=2))

    # Copy runtime path note into runtime dir (mutable) so Phase 10 operators see pointer to immutable snapshot & validator
    atomic_write_text(runtime_dir / "RUNTIME_STATE_README.json", json.dumps({
        "runtime_dir": str(runtime_dir), "immutable_snapshot_root": str(snap_root),
        "writeback_subdir": "writeback", "retry_pending_subdir": "retry_pending",
        "note": "本目录为 Phase 10 未来运行时唯一可写目录（当前 writeback 为空，未产生任何 AI 标签）",
    }, ensure_ascii=False, indent=2))

    # IDENTITY_AND_HASH_MANIFEST.json
    identity_hash_man = {
        "canonical_unique_record_ids_count": total_canon,
        "sorted_canonical_record_ids_sha256": sorted_cids_sha,
        "bridge_sorted_pairs_sha256": None,
        "files_sha256": dict(copied_files),
    }
    bridge_p = data_dir / "cross_source_dedupe_bridge_latest.parquet"
    if bridge_p.is_file() and copied_files["data/cross_source_dedupe_bridge_latest.parquet"]["rows"] > 0:
        bpairs = [(r["duplicate_record_id"], r["canonical_record_id"]) for r in pq.read_table(str(bridge_p), columns=["duplicate_record_id", "canonical_record_id"]).to_pylist()]
        bpairs.sort()
        identity_hash_man["bridge_sorted_pairs_sha256"] = sha256_bytes("\n".join(f"{a}|{b}" for a, b in bpairs).encode("utf-8"))
    atomic_write_text(snap_root / "IDENTITY_AND_HASH_MANIFEST.json", json.dumps(identity_hash_man, ensure_ascii=False, indent=2))

    # SHA256SUMS.json for all files currently in snapshot (except SHA256SUMS itself)
    sha_sums = {}
    for fp in sorted(snap_root.rglob("*")):
        if fp.is_file() and fp.name != "SHA256SUMS.json":
            rel = str(fp.relative_to(snap_root)).replace("\\", "/")
            sha_sums[rel] = {"sha256": sha256_file(fp), "bytes": fp.stat().st_size}
    root_chain = sha256_bytes("\n".join(f"{k}:{sha_sums[k]['sha256']}" for k in sorted(sha_sums)).encode("utf-8"))
    sha_sums_doc = {"root_hash_sha256": root_chain, "files": sha_sums}
    atomic_write_text(snap_root / "SHA256SUMS.json", json.dumps(sha_sums_doc, ensure_ascii=False, indent=2))

    # Independent verify_snapshot.py inside snapshot root (stdlib only)
    verify_py = (
        "#!/usr/bin/env python3\n"
        "\"\"\"Verify frozen snapshot file hashes against SHA256SUMS.json (stdlib only).\"\"\"\n"
        "import hashlib, json, sys\n"
        "from pathlib import Path\n"
        "root = Path(__file__).resolve().parent\n"
        "doc = json.loads((root / 'SHA256SUMS.json').read_text(encoding='utf-8'))\n"
        "bad = []\n"
        "for rel, meta in sorted(doc['files'].items()):\n"
        "    fp = root / rel\n"
        "    if not fp.is_file():\n"
        "        bad.append((rel, 'missing')); continue\n"
        "    h = hashlib.sha256(fp.read_bytes()).hexdigest()\n"
        "    if h != meta['sha256']:\n"
        "        bad.append((rel, 'sha256_mismatch'))\n"
        "chain = hashlib.sha256('\\n'.join(f\"{k}:{doc['files'][k]['sha256']}\" for k in sorted(doc['files'])).encode('utf-8')).hexdigest()\n"
        "ok = (not bad) and (chain == doc['root_hash_sha256'])\n"
        "print('SNAPSHOT_VERIFY_OK' if ok else 'SNAPSHOT_VERIFY_FAIL', 'files=' + str(len(doc['files'])), 'bad=' + str(bad[:5]))\n"
        "sys.exit(0 if ok else 1)\n"
    )
    atomic_write_text(snap_root / "verify_snapshot.py", verify_py)

    # Freeze read-only: files 0444 then dirs 0555 (bottom-up so chmod succeeds)
    for fp in sorted(snap_root.rglob("*")):
        if fp.is_file():
            os.chmod(str(fp), 0o444)
    for dp in sorted([p for p in snap_root.rglob("*") if p.is_dir()], key=lambda p: -len(p.parts)):
        os.chmod(str(dp), 0o555)
    os.chmod(str(snap_root), 0o555)

    # Verify after freeze via subprocess-free direct hash check of SHA256SUMS root
    doc_after = json.loads((snap_root / "SHA256SUMS.json").read_text(encoding="utf-8"))
    assert doc_after["root_hash_sha256"] == root_chain
    (runtime_dir / "SNAPSHOT_FROZEN_RESULT.json").write_text(json.dumps({
        "snapshot_root": str(snap_root), "root_hash_sha256": root_chain, "canonical_rows": total_canon,
        "phase10_batch_rows": shard_info["summary"]["total_rows"], "logical_batches": shard_info["summary"]["logical_batch_count"],
        "elapsed_s": round(time.time() - t0, 2),
    }, ensure_ascii=False, indent=2), encoding="utf-8")

    return {
        "snapshot_root": str(snap_root),
        "root_hash_sha256": root_chain,
        "canonical_rows": total_canon,
        "phase10_batch_rows": shard_info["summary"]["total_rows"],
        "logical_batches": shard_info["summary"]["logical_batch_count"],
        "runtime_dir": str(runtime_dir),
        "files_frozen_count": len(sha_sums),
        "elapsed_s": round(time.time() - t0, 2),
    }
