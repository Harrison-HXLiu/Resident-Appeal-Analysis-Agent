"""Lab offline processor for streamed local historical XLSX files (ZERO NETWORK, nice(15), resumable).

Reads tar archive on /ssd one member at a time (bounded RAM), keeps ONLY whitelisted columns
(never contact/phone/ID/name columns), computes exact Phase-compatible content_date_hash_v2
against historical_index_v2 (4,582,548 hashes), redacts text with Phase 2 privacy rules v0.2.2,
quarantines residual-PII rows (never writes unmasked text to disk), dedupes within new batch,
writes masked Parquet shards per source and per-file checkpoint state (survives restarts).

Every emitted row: classification_status='PENDING_ANNOTATION', statistics_eligible=False.
"""
from __future__ import annotations
import datetime as dt
import hashlib
import io
import json
import os
import re
import sys
import time
import tarfile
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase92_code")
sys.path.insert(0, "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src")
os.environ["NATIONAL_PRIVACY_RULES"] = "/ssd/rads_phase92_code/configs/privacy_rules.yaml"

import numpy as np  # noqa: E402
import openpyxl  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from collection.phase9.hashes import HistoricalHashIndex, content_hash_phase1, content_date_hash_v2, normalized_body_hash, sha256_hex  # noqa: E402
from collection.phase9 import privacy_guard  # noqa: E402

WORK = Path("/ssd/rads_phase92_offline")
WORK.mkdir(parents=True, exist_ok=True)
OUT_ROOT = Path("/ssd/rads_phase92_candidates/local_hist_xlsx")
OUT_ROOT.mkdir(parents=True, exist_ok=True)
TAR_PATH = WORK / "local_xlsx_stream.tar"
STATE_JSON = WORK / "processor_state.json"
SUMMARY_JSON = WORK / "summary.json"
HEARTBEAT_JSON = WORK / "heartbeat.json"

HI = HistoricalHashIndex(Path("/ssd/rads_phase90/reference/historical_index_v2"))
CITY289 = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))

# Build city alias lookup from path segment / city cell -> city_id (unique aliases only)
def city_aliases(cn: str) -> list[str]:
    out = [cn]
    if cn.endswith("市") and len(cn) >= 3:
        out.append(cn[:-1])
    elif cn.endswith("自治州"):
        s = re.sub(r"自治州$", "", cn)
        s = re.sub(r"(朝鲜族|土家族苗族|苗族侗族|土家族|苗族|侗族|藏族|羌族|彝族|回族|蒙古族|哈萨克族|柯尔克孜族|维吾尔族|壮族|瑶族|白族|傣族|哈尼族|布依族|傈僳族|景颇族|拉祜族|佤族|纳西族|黎族)", "", s)
        if 2 <= len(s) <= 4:
            out.append(s)
    elif cn.endswith("盟"):
        out.append(cn[:-1])
    elif cn.endswith("地区"):
        out.append(cn[:-2])
    return list(dict.fromkeys(out))

tmp_alias = defaultdict(list)
for cid, cm in CITY289.items():
    for al in city_aliases(cm["city_name"]):
        pair = (cid, cm["city_name"], cm["province"])
        if pair not in tmp_alias[al]:
            tmp_alias[al].append(pair)
ALIAS_MAP = {k: v[0] for k, v in tmp_alias.items() if len(v) == 1}

PROV_HINTS = ["北京", "天津", "河北", "山西", "内蒙古", "辽宁", "吉林", "黑龙江", "上海", "江苏", "浙江", "安徽", "福建", "江西", "山东",
              "河南", "湖北", "湖南", "广东", "广西", "海南", "重庆", "四川", "贵州", "云南", "西藏", "陕西", "甘肃", "青海", "宁夏", "新疆"]

TAG_STRIP_RE = re.compile(r"<[^>]+>")
WS_RE = re.compile(r"\s+")

def clean_plain(v) -> str:
    if v is None:
        return ""
    if isinstance(v, (dt.datetime, dt.date)):
        return v.strftime("%Y-%m-%d %H:%M:%S") if isinstance(v, dt.datetime) else v.isoformat()
    s = str(v).replace("\xa0", " ").replace("\r\n", "\n").replace("\r", "\n")
    if "<" in s and ">" in s:
        s = TAG_STRIP_RE.sub(" ", s)
    return WS_RE.sub(" ", s).strip()


def parse_date(v) -> str | None:
    if v is None or v == "":
        return None
    if isinstance(v, dt.datetime):
        d = v.date()
    elif isinstance(v, dt.date):
        d = v
    elif isinstance(v, (int, float)) and not isinstance(v, bool):
        if not (20000 <= float(v) <= 50000):
            return None
        try:
            d = (dt.datetime(1899, 12, 30) + dt.timedelta(days=float(v))).date()
        except Exception:
            return None
    else:
        s = str(v).strip()
        m = re.search(r"((?:19|20)\d{2})\s*[-/年\.]\s*(\d{1,2})\s*[-/月\.]\s*(\d{1,2})", s)
        if m:
            y, mo, dd = int(m.group(1)), int(m.group(2)), int(m.group(3))
            try:
                d = dt.date(y, mo, dd)
            except ValueError:
                return None
        else:
            m2 = re.fullmatch(r"\s*((?:19|20)\d{2})\s*年\s*", s)
            if m2:
                return None  # year only insufficient for content_date exact pairing
            return None
    if not (dt.date(1995, 1, 1) <= d <= dt.date(2026, 12, 31)):
        return None
    return d.isoformat()


def map_headers(hdr: list[str]) -> dict[str, int | None]:
    """Strict priority mapping. Never maps 时间/单位/部门 columns into body/reply."""
    h_clean = [(i, re.sub(r"\s+", "", h or "")) for i, h in enumerate(hdr) if h and str(h).strip()]

    def pick(exact_list: list[str], contains_rules: list[tuple[str, str]]) -> int | None:
        for e in exact_list:
            for i, h in h_clean:
                if h == e:
                    return i
        for inc, exc in contains_rules:
            for i, h in h_clean:
                if inc in h and not any(x in h for x in exc.split("|")):
                    return i
        return None

    m = {}
    m["title"] = pick(["留言标题", "信件标题", "来件标题", "信访标题", "标题", "主题", "事项主题", "信件名称", "来信标题"],
                      [("标题", "回复|答复|编号"), ("主题", "回复|答复")])
    m["body"] = pick(["公开信访内容", "事项内容", "来信内容", "来件内容", "信件内容", "公开内容", "信访内容", "留言内容", "内容", "正文", "诉求内容", "问题描述", "反映问题"],
                     [("内容", "回复|答复|办理|处理|结果|标题|单位|部门"), ("正文", "回复|答复"), ("诉求", "时间|单位|回复|答复")])
    m["reply"] = pick(["公开答复内容", "回复情况", "回复内容", "答复内容", "办理结果", "答复结果", "处理情况", "处理结果", "答复意见", "办理答复"],
                      [("回复", "时间|日期|单位|部门|人|状态"), ("答复", "时间|日期|单位|部门|人|状态"), ("办理结果", "时间")])
    m["dept"] = pick(["回复单位", "答复单位", "回复部门", "答复部门", "办理单位", "承办单位", "处理单位", "部门"],
                     [("单位", "时间"), ("部门", "时间")])
    m["post_date"] = pick(["留言时间", "来信时间", "来件时间", "信访日期", "来信日期", "提交时间", "发布时间", "受理时间", "反映时间", "日期", "时间"],
                          [("来信", "内容|编号|人|标题"), ("留言", "内容|编号|人|标题"), ("提交", "人"), ("日期", "答复|回复|办结|办理")])
    m["reply_date"] = pick(["回复时间", "答复时间", "办理时间", "办结时间", "处理时间", "答复日期", "回复日期", "办结日期"],
                           [("办结", "编号")])
    m["category"] = pick(["留言类型", "来件类型", "类型", "分类", "类别", "信访类别", "来信类别"], [("类别", "")])
    m["external_id"] = pick(["信访件编号", "编号", "信件编号", "受理编号", "工单编号", "流水号", "件编号"], [("编号", "身份")])
    m["url"] = pick(["链接", "原文链接", "详情链接", "url", "URL", "网页链接"], [("链接", "")])
    m["city_cell"] = pick(["城市", "地市", "所属城市", "城市名称", "所在市"], [("地市", "")])
    return m


SCHEMA_COLS = [
    ("schema_version", pa.string()), ("message_id", pa.string()), ("record_id", pa.string()), ("record_key", pa.string()),
    ("identity_key", pa.string()), ("identity_key_type", pa.string()), ("source_id", pa.string()), ("platform_id", pa.string()),
    ("platform_key", pa.string()), ("external_id", pa.string()), ("source_url", pa.string()), ("source_file_locator", pa.string()),
    ("file_sha256", pa.string()), ("title_masked", pa.string()), ("content_masked", pa.string()), ("reply_masked", pa.string()),
    ("title", pa.string()), ("content", pa.string()), ("reply", pa.string()), ("department_masked", pa.string()), ("reply_unit", pa.string()),
    ("dept", pa.string()), ("post_date", pa.string()), ("post_time", pa.string()), ("reply_date", pa.string()), ("first_reply_date", pa.string()),
    ("response_efficiency_days", pa.int64()), ("first_reply_interval_days", pa.int64()), ("response_efficiency_status", pa.string()),
    ("response_efficiency_basis", pa.string()), ("province", pa.string()), ("city", pa.string()), ("reporting_city_id", pa.string()),
    ("mapping_status", pa.string()), ("valid_for_city", pa.bool_()), ("ctype_raw", pa.string()), ("category", pa.string()),
    ("platform_status_raw", pa.string()), ("dataset_origin", pa.string()), ("in_historical", pa.bool_()), ("in_new_source", pa.bool_()),
    ("is_canonical_in_candidates", pa.bool_()), ("synthetic", pa.bool_()), ("text_values_are_masked", pa.bool_()),
    ("masked_text_rule_version", pa.string()), ("classification_status", pa.string()), ("label_source", pa.string()),
    ("attribute_label_source", pa.string()), ("topic_l1", pa.string()), ("topic_l1_id", pa.string()), ("topic_l1_name", pa.string()),
    ("topic_l2", pa.string()), ("topic_l2_id", pa.string()), ("topic_l2_name", pa.string()), ("nature", pa.string()),
    ("nature_label_status", pa.string()), ("sentiment", pa.string()), ("sentiment_label_status", pa.string()),
    ("response_mode", pa.string()), ("response_mode_label_status", pa.string()), ("statistics_eligible", pa.bool_()),
    ("batch_id", pa.string()), ("imported_at", pa.string()), ("content_date_hash", pa.string()), ("content_hash", pa.string()),
    ("norm_body_hash", pa.string()), ("version_no", pa.int64()), ("is_current", pa.bool_()),
]
ARROW_SCHEMA = pa.schema(SCHEMA_COLS)


def infer_city_from_path(rel_path: str) -> tuple[str | None, str | None, str]:
    parts = [x for x in rel_path.replace("\\", "/").split("/") if x]
    # Prefer deepest segment match first (filename stem before parent folder)
    for seg in reversed(parts):
        s = re.sub(r"\.xlsx?$", "", seg, flags=re.I)
        s_clean = s.replace("✅", "").strip()
        # exact alias or contains unique city name with non-greedy check
        for al in sorted(ALIAS_MAP.keys(), key=len, reverse=True):
            if len(al) >= 2 and (s_clean == al or s_clean.startswith(al + "_") or s_clean.startswith(al + "-") or al in s_clean):
                # avoid province-name false positive on 2-char alias like 吉林 (省名) if segment is 吉林省
                if al == "吉林" and s_clean.startswith("吉林省"):
                    continue
                cid, cname, prov = ALIAS_MAP[al]
                return cid, cname, prov
    for seg in parts:
        for pshort in PROV_HINTS:
            if pshort in seg:
                prov_full = next((v["province"] for v in CITY289.values() if v["province"].startswith(pshort)), None)
                return None, None, prov_full or ""
    return None, None, ""


class ShardWriter:
    def __init__(self, source_dir: Path, source_id: str, max_rows: int = 10000):
        self.dir = source_dir
        self.dir.mkdir(parents=True, exist_ok=True)
        self.source_id = source_id
        self.max_rows = max_rows
        self.writer = None
        self.buf = []
        self.part_idx = 0
        self.total_rows = 0
        self.manifest = []

    def write_row(self, row: dict):
        self.buf.append(row)
        if len(self.buf) >= self.max_rows:
            self.flush()

    def flush(self):
        if not self.buf:
            return
        if self.writer is None:
            self.part_idx += 1
            p = self.dir / f"part_{self.part_idx:05d}.parquet"
            self.writer = pq.ParquetWriter(str(p), ARROW_SCHEMA, compression="zstd")
        table = pa.Table.from_pylist(self.buf, schema=ARROW_SCHEMA)
        self.writer.write_table(table)
        self.total_rows += len(self.buf)
        self.buf.clear()

    def close(self):
        if self.buf:
            self.flush()
        if self.writer is not None:
            self.writer.close()
            self.writer = None
        for p in sorted(self.dir.glob("part_*.parquet")):
            self.manifest.append({"file": str(p), "sha256": hashlib.sha256(p.read_bytes()).hexdigest(), "bytes": p.stat().st_size})


def main():
    os.nice(15)
    t0 = time.time()
    state = json.loads(STATE_JSON.read_text(encoding="utf-8")) if STATE_JSON.exists() else {"done_files": [], "per_file": {}}
    done_set = set(state["done_files"])
    batch_id = "p92_local_hist_" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d")

    # Running dedupe state persisted across resume (load canonical hashes from already-written summary shards? keep within-process set + rebuild seen from existing parquet on resume)
    seen_cd_hashes = set()
    body_hash_dates = defaultdict(list)
    canon_by_key = {}
    # Rebuild seen hashes from existing parquet files on resume (bounded columns only -> low RAM)
    if done_set:
        for p in OUT_ROOT.rglob("part_*.parquet"):
            t = pq.read_table(str(p), columns=["content_date_hash", "norm_body_hash", "post_date", "record_id"])
            for cd, nb, pd_s, rid in zip(t["content_date_hash"].to_pylist(), t["norm_body_hash"].to_pylist(), t["post_date"].to_pylist(), t["record_id"].to_pylist()):
                if cd:
                    seen_cd_hashes.add(cd)
                    canon_by_key.setdefault(("cd", cd), rid)
                if nb and pd_s:
                    try:
                        d0 = dt.date.fromisoformat(pd_s)
                        for d1 in body_hash_dates[nb]:
                            if abs((d0 - d1).days) <= 7:
                                break
                        else:
                            body_hash_dates[nb].append(d0)
                    except Exception:
                        pass

    run_totals = Counter()
    file_results = dict(state.get("per_file", {}))

    def write_hb(i, total_f, current):
        hb = {
            "state": "RUNNING", "pid": os.getpid(), "at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "files_processed_this_run": i, "total_tar_files_estimated": total_f, "current_file": current,
            "totals_this_run": dict(run_totals), "elapsed_s": round(time.time() - t0, 1),
        }
        tmp = HEARTBEAT_JSON.with_suffix(".tmp")
        tmp.write_text(json.dumps(hb, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, HEARTBEAT_JSON)

    # Count members first quickly by scanning tar headers without reading data? Tar seek on uncompressed file is fast.
    with tarfile.open(str(TAR_PATH), mode="r") as tf_scan:
        all_members = [m for m in tf_scan.getmembers() if m.isfile() and m.name.lower().endswith((".xlsx", ".xls"))]
    total_f = len(all_members)
    del tf_scan

    # Process one member per fresh tar.open handle seek? Use random access by member name via tar.extractfile(member) (seekable file on local disk - O(1) seek!).
    tf = tarfile.open(str(TAR_PATH), mode="r")
    for idx, m in enumerate(all_members, 1):
        rel = m.name
        if rel in done_set:
            continue
        write_hb(idx - 1, total_f, rel)
        fobj = tf.extractfile(m)
        raw = fobj.read() if fobj else b""
        fsha = hashlib.sha256(raw).hexdigest()
        f_stat = Counter()
        file_city_cids = Counter()
        # Use source_id from normalized parent folder name (stable across runs) + file stem
        src_slug = re.sub(r"[^0-9A-Za-z\u4e00-\u9fff]+", "_", Path(rel).stem)[:40]
        parent_slug = re.sub(r"[^0-9A-Za-z\u4e00-\u9fff]+", "_", Path(rel).parent.name)[:30]
        source_id = f"local_file__{parent_slug}_{src_slug}_{fsha[:8]}"
        source_dir = OUT_ROOT / hashlib.sha256(source_id.encode()).hexdigest()[:16]

        path_city_id, path_city_name, path_prov = infer_city_from_path(rel)
        hdr_map = None
        wb = None
        writer = None
        quarantine_buf = []

        try:
            wb = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
            raw = b""  # release bytes reference early (BytesIO keeps ref inside wb while open)
            del raw
            for ws in wb.worksheets:
                sheet_name = ws.title
                rows_iter = ws.iter_rows(values_only=True)
                hdr = None
                pending = []

                def flush_pending():
                    nonlocal writer
                    if not pending:
                        return
                    cds = [x["cd"] for x in pending]
                    ph = HI.contains_content_date(cds)
                    for x, is_hist in zip(pending, ph):
                        f_stat["parsed_rows"] += 1
                        if not x["body"] or len(x["body"]) < 10:
                            f_stat["dropped_empty_or_short_body"] += 1
                            continue
                        if not x["post_date"]:
                            f_stat["dropped_invalid_date"] += 1
                            continue
                        if is_hist:
                            f_stat["historical_duplicate_content_date"] += 1
                            continue
                        cd = x["cd"]
                        if cd in seen_cd_hashes:
                            f_stat["new_batch_duplicate_content_date"] += 1
                            continue
                        nb = x["nb"]
                        is_cross_dup = False
                        if nb:
                            try:
                                d0 = dt.date.fromisoformat(x["post_date"])
                                for d1 in body_hash_dates.get(nb, []):
                                    if abs((d0 - d1).days) <= 7:
                                        is_cross_dup = True
                                        break
                            except Exception:
                                pass
                        if is_cross_dup:
                            f_stat["new_batch_cross_source_text_dup"] += 1
                            continue

                        # PII redaction & residual check BEFORE writing any text
                        tm, rinfo_t = privacy_guard.redact_and_check(x["title"])
                        bm, rinfo_b = privacy_guard.redact_and_check(x["body"])
                        rm, rinfo_r = privacy_guard.redact_and_check(x["reply"] or "")
                        dept_m, _ = privacy_guard.redact_and_check(x["dept"] or "")
                        f_stat["privacy_checked"] += 1
                        if not (rinfo_t["pass"] and rinfo_b["pass"] and rinfo_r["pass"]):
                            f_stat["pii_residual_quarantined"] += 1
                            # Write masked-only row to quarantine dir for manual audit (never clean silver)
                            qdir = WORK / "quarantine_masked"
                            qdir.mkdir(exist_ok=True)
                            with (qdir / "quarantine_rows.jsonl").open("a", encoding="utf-8") as qf:
                                qf.write(json.dumps({"source_file": rel, "sheet": sheet_name, "row_idx": x["row_no"], "title_masked": tm, "reason": "residual_pii_regex_after_redaction"}, ensure_ascii=False) + "\n")
                            continue

                        # Passed all gates -> canonical new candidate
                        seen_cd_hashes.add(cd)
                        if nb:
                            body_hash_dates[nb].append(dt.date.fromisoformat(x["post_date"]))
                        ik = sha256_hex("content_date|" + cd)
                        ikt = "content_date_sha256"
                        msg_id = "msg_" + sha256_hex("msg|" + ik)[:32]
                        rec_id = "rec_" + sha256_hex("rec|" + ik)[:32]

                        # Geography
                        cid = x["city_cid"] or path_city_id
                        cname = CITY289[cid]["city_name"] if cid else x["city_cell_text"]
                        prov = CITY289[cid]["province"] if cid else path_prov
                        ms = "MATCHED_289_REPORT_CITY" if cid else ("PATH_OR_COLUMN_UNMAPPED_TO_289")
                        file_city_cids[cname or "UNKNOWN"] += 1

                        rd = x["reply_date"]
                        pd_s = x["post_date"]
                        eff_days = None
                        eff_st = "NO_VALID_REPLY_DATE"
                        if rd and pd_s:
                            try:
                                eff_days = (dt.date.fromisoformat(rd) - dt.date.fromisoformat(pd_s)).days
                                eff_st = "OK" if eff_days >= 0 else "NEGATIVE_INTERVAL"
                                if eff_days < 0:
                                    eff_days = None
                            except Exception:
                                eff_st = "INVALID_INTERVAL"

                        row_out = {
                            "schema_version": "rads-phase9-standard-message-1.0.0",
                            "message_id": msg_id, "record_id": rec_id, "record_key": ik,
                            "identity_key": ik, "identity_key_type": ikt,
                            "source_id": source_id, "platform_id": ("local_xlsx_url:" + x["url_host"]) if x["url_host"] else "local_xlsx_unlabeled_platform",
                            "platform_key": source_id, "external_id": x["external_id"] or cd[:24],
                            "source_url": x["source_url"] or "",
                            "source_file_locator": f"{rel}#{sheet_name}!row{x['row_no']}", "file_sha256": fsha,
                            "title_masked": tm, "content_masked": bm, "reply_masked": rm or None,
                            "title": tm, "content": bm, "reply": rm or None,
                            "department_masked": dept_m or None, "reply_unit": dept_m or None, "dept": dept_m or None,
                            "post_date": pd_s, "post_time": x["post_time"], "reply_date": rd, "first_reply_date": rd,
                            "response_efficiency_days": eff_days, "first_reply_interval_days": eff_days,
                            "response_efficiency_status": eff_st,
                            "response_efficiency_basis": "calendar_days_reply_date_minus_post_date_masked_candidate",
                            "province": prov, "city": cname, "reporting_city_id": cid,
                            "mapping_status": ms, "valid_for_city": bool(cid),
                            "ctype_raw": x["category"], "category": x["category"], "platform_status_raw": None,
                            "dataset_origin": "local_uningested_xlsx", "in_historical": False, "in_new_source": True,
                            "is_canonical_in_candidates": True, "synthetic": False, "text_values_are_masked": True,
                            "masked_text_rule_version": str(rinfo_b.get("rules_version") or "phase2-privacy-v0.2.2"),
                            "classification_status": "PENDING_ANNOTATION", "label_source": "unlabeled_pending_annotation_paid_api_paused",
                            "attribute_label_source": "pending_batch_annotation",
                            "topic_l1": None, "topic_l1_id": None, "topic_l1_name": None,
                            "topic_l2": None, "topic_l2_id": None, "topic_l2_name": None,
                            "nature": None, "nature_label_status": "PENDING_ANNOTATION",
                            "sentiment": None, "sentiment_label_status": "PENDING_ANNOTATION",
                            "response_mode": None, "response_mode_label_status": "PENDING_ANNOTATION",
                            "statistics_eligible": False,
                            "batch_id": batch_id, "imported_at": dt.datetime.now(dt.timezone.utc).isoformat(),
                            "content_date_hash": cd, "content_hash": x["ch"], "norm_body_hash": nb,
                            "version_no": 1, "is_current": True,
                        }
                        if writer is None:
                            writer = ShardWriter(source_dir, source_id, 10000)
                        writer.write_row(row_out)
                        f_stat["new_unique_candidates_written"] += 1
                    pending.clear()

                for r_idx, row_vals in enumerate(rows_iter, 1):
                    if row_vals is None or all(v is None for v in row_vals):
                        continue
                    if hdr is None:
                        cand_hdr = [str(v).strip() if v is not None else "" for v in row_vals]
                        # heuristic header row: contains at least one of body/title keywords and mostly short strings
                        joined = "|".join(cand_hdr)
                        if any(k in joined for k in ("内容", "标题", "来信", "留言", "信访", "主题")) and len(joined) < 500:
                            hdr = cand_hdr
                            hdr_map = map_headers(hdr)
                            f_stat["header_mapped_body_col"] = hdr_map["body"] is not None
                            f_stat["header_mapped_date_col"] = hdr_map["post_date"] is not None
                        continue
                    if hdr_map is None or hdr_map["body"] is None:
                        continue
                    f_stat["raw_rows"] += 1

                    def gv(col_key):
                        idx_c = hdr_map.get(col_key)
                        if idx_c is None or idx_c >= len(row_vals):
                            return ""
                        return row_vals[idx_c]

                    body_s = clean_plain(gv("body"))
                    title_s = clean_plain(gv("title"))
                    reply_s = clean_plain(gv("reply"))
                    pd_s = parse_date(gv("post_date"))
                    rd_s = parse_date(gv("reply_date"))
                    url_s = clean_plain(gv("url"))
                    if not url_s.startswith("http"):
                        url_s = ""
                    url_host = ""
                    if url_s:
                        m_u = re.match(r"https?://([^/:]+)", url_s)
                        url_host = m_u.group(1) if m_u else ""

                    # city cell mapping if explicit city column
                    city_cell_text = clean_plain(gv("city_cell"))
                    city_cid = None
                    if city_cell_text:
                        cc = re.sub(r"\s+", "", city_cell_text)
                        for al, (cid_c, cn_c, pv_c) in ALIAS_MAP.items():
                            if cc == al or cc == cn_c:
                                city_cid = cid_c
                                break
                    ext_s = clean_plain(gv("external_id"))
                    cd_hex = content_date_hash_v2(title_s, body_s, pd_s or "")
                    ch_hex = content_hash_phase1(title=title_s, body=body_s, reply_body=reply_s, department_raw=clean_plain(gv("dept")),
                                                 message_date=pd_s, reply_date=rd_s, raw_category=clean_plain(gv("category")))
                    nb_hex = normalized_body_hash(body_s)
                    post_time_s = None
                    pv_raw = gv("post_date")
                    if isinstance(pv_raw, dt.datetime) and (pv_raw.hour or pv_raw.minute):
                        post_time_s = pv_raw.strftime("%Y-%m-%d %H:%M:%S")

                    pending.append({
                        "cd": cd_hex, "ch": ch_hex, "nb": nb_hex, "title": title_s, "body": body_s, "reply": reply_s,
                        "dept": clean_plain(gv("dept")), "post_date": pd_s, "reply_date": rd_s, "post_time": post_time_s,
                        "category": clean_plain(gv("category")), "external_id": ext_s[:80], "source_url": url_s, "url_host": url_host,
                        "city_cid": city_cid, "city_cell_text": city_cell_text, "row_no": r_idx,
                    })
                    if len(pending) >= 2000:
                        try:
                            flush_pending()
                        except Exception as be:
                            f_stat["batch_error_count"] = f_stat.get("batch_error_count", 0) + 1
                            f_stat["last_batch_error"] = f"{type(be).__name__}: {str(be)[:160]}"
                            pending.clear()
                try:
                    flush_pending()
                except Exception as be:
                    f_stat["batch_error_count"] = f_stat.get("batch_error_count", 0) + 1
                    f_stat["last_batch_error"] = f"{type(be).__name__}: {str(be)[:160]}"
                    pending.clear()
            wb.close()
            wb = None
        except Exception as e:
            f_stat["file_error"] = f"{type(e).__name__}: {str(e)[:200]}"
            if wb is not None:
                try:
                    wb.close()
                except Exception:
                    pass
        finally:
            if writer is not None:
                writer.close()

        f_stat["source_id"] = source_id
        f_stat["city_distribution_top5"] = dict(file_city_cids.most_common(5))
        file_results[rel] = dict(f_stat)
        done_set.add(rel)
        # Atomic state save after every file (resumable per-file checkpoint)
        tmp_s = STATE_JSON.with_suffix(".tmp")
        tmp_s.write_text(json.dumps({"done_files": sorted(done_set), "per_file": file_results}, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp_s, STATE_JSON)
        for k in ("raw_rows", "historical_duplicate_content_date", "pii_residual_quarantined", "new_unique_candidates_written", "dropped_empty_or_short_body", "dropped_invalid_date"):
            run_totals[k] += int(f_stat.get(k) or 0)

    tf.close()
    write_hb(total_f, total_f, "DONE")
    summary = {
        "status": "COMPLETED", "finished_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "elapsed_s": round(time.time() - t0, 1), "files_total_in_tar": total_f, "files_done": len(done_set),
        "run_totals": dict(run_totals), "out_root": str(OUT_ROOT),
        "all_rows_classification_status": "PENDING_ANNOTATION", "all_rows_statistics_eligible": False,
        "dedupe_rule": "content_date_hash_v2 (verified Phase-compatible) not in historical_index_v2 + within-batch content_date & ±7d norm_body_hash dedupe",
        "privacy_rule": "Phase2 privacy_rules v0.2.2 redact + residual regex quarantine; contact/phone/ID columns never read",
    }
    SUMMARY_JSON.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    # Build cross-file summary across ALL per_file stats (including prior resumed runs)
    all_time = Counter()
    for fs in file_results.values():
        for k in ("raw_rows", "historical_duplicate_content_date", "new_batch_duplicate_content_date", "new_batch_cross_source_text_dup", "pii_residual_quarantined", "new_unique_candidates_written", "dropped_empty_or_short_body", "dropped_invalid_date"):
            all_time[k] += int(fs.get(k) or 0)
    summary["all_time_totals"] = dict(all_time)
    SUMMARY_JSON.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_h = HEARTBEAT_JSON.with_suffix(".tmp")
    tmp_h.write_text(json.dumps({"state": "COMPLETED", "at": summary["finished_at"], "files_done": len(done_set), "all_time_totals": dict(all_time)}, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_h, HEARTBEAT_JSON)
    print(json.dumps({"COMPLETED": True, "all_time_totals": dict(all_time)}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
