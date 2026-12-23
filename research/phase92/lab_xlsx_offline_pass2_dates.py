"""Pass 2 date-alias recovery over files with dropped_invalid_date > 0 from pass 1 (offline, nice 15, zero network).

Reuses pass-1 module's schema, ShardWriter, clean_plain, geo mapping and privacy redaction, with expanded
date-column aliases and date parsers. Preloads ALL pass-1 content_date_hash and norm_body_hash values to
guarantee global uniqueness across pass1 + pass2 combined canonical candidates.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import importlib.util
import io
import json
import os
import re
import time
import tarfile
from collections import Counter, defaultdict
from pathlib import Path

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq

os.nice(15)

W = Path("/ssd/rads_phase92_offline")
P1_OUT = Path("/ssd/rads_phase92_candidates/local_hist_xlsx")
P2_OUT = Path("/ssd/rads_phase92_candidates/local_hist_xlsx_pass2_dates")
P2_OUT.mkdir(parents=True, exist_ok=True)
P2_STATE = W / "pass2_state.json"
P2_SUMMARY = W / "summary_pass2.json"
P2_HB = W / "pass2_heartbeat.json"

spec = importlib.util.spec_from_file_location("p1proc", str(W / "lab_xlsx_offline_dedupe_processor.py"))
P1 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(P1)

HI = P1.HI
CITY289 = P1.CITY289


def map_headers_v2(hdr: list[str]) -> dict[str, int | None]:
    h_clean = [(i, re.sub(r"\s+", "", str(h or ""))) for i, h in enumerate(hdr) if h and str(h).strip()]
    # never map ID/serial columns to text or date fields
    def is_id_col(h: str) -> bool:
        return bool(re.search(r"(编号|单号|流水号|序列号|^id$|编号$|受理号|查询码)", h, re.I))

    h_text = [(i, h) for i, h in h_clean if not is_id_col(h)]

    def pick(exact_list: list[str], contains_rules: list[tuple[str, str]], pool=None) -> int | None:
        use = pool if pool is not None else h_text
        for e in exact_list:
            for i, h in use:
                if h == e:
                    return i
        for inc, exc in contains_rules:
            for i, h in use:
                if inc in h and not any(x in h for x in exc.split("|")):
                    return i
        return None

    m = {}
    m["title"] = pick(["留言标题", "信件标题", "来件标题", "信访标题", "标题", "主题", "事项主题", "信件名称", "来信标题", "诉求标题", "问题标题"],
                      [("标题", "回复|答复|编号"), ("主题", "回复|答复")])
    m["body"] = pick(["公开信访内容", "事项内容", "来信内容", "来件内容", "信件内容", "公开内容", "信访内容", "留言内容", "内容", "正文", "诉求内容", "问题描述", "反映问题", "诉求描述", "咨询内容", "问题内容"],
                     [("内容", "回复|答复|办理|处理|结果|详情|标题|单位|部门|类型"), ("正文", "回复|答复"), ("诉求", "时间|单位|回复|答复|标题|类型"), ("描述", "回复|答复")])
    m["reply"] = pick(["公开答复内容", "回复情况", "回复内容", "答复内容", "办理结果", "答复结果", "处理情况", "处理结果", "答复意见", "办理答复", "回复详情", "答复详情", "最终回复意见", "办理回复"],
                      [("回复", "时间|日期|单位|部门|人|状态|类型"), ("答复", "时间|日期|单位|部门|人|状态"), ("详情", "时间|日期")])
    m["dept"] = pick(["回复单位", "答复单位", "回复部门", "答复部门", "办理单位", "承办单位", "处理单位", "所属部门", "部门", "回复人", "办理部门"],
                     [("单位", "时间"), ("部门", "时间")])
    m["post_date"] = pick(
        ["留言时间", "来信时间", "来件时间", "信访日期", "来信日期", "提交时间", "提交日期", "发布时间", "受理时间", "受理日期",
         "反映时间", "诉求时间", "递交时间", "登记时间", "登记日期", "写信时间", "写信日期", "留言日期", "诉求日期", "发帖时间",
         "发表时间", "提出时间", "办件时间", "办件日期", "咨询时间", "建议时间", "发表日期", "日期", "时间"],
        [("时间", "回复|答复|办理|办结|归档|处理|反馈|结束|完成|审核|截至|更新|预约"),
         ("日期", "回复|答复|办理|办结|归档|处理|反馈|结束|完成|审核|截至")],
    )
    m["reply_date"] = pick(["回复时间", "答复时间", "办理时间", "办结时间", "处理时间", "答复日期", "回复日期", "办结日期", "回复日期", "归档时间", "反馈时间"],
                           [("归档", "编号")])
    m["category"] = pick(["留言类型", "来件类型", "类型", "分类", "类别", "信访类别", "来信类别", "办件类型", "诉求类型", "留言类别"], [("类型", "")])
    m["external_id"] = pick(["信访件编号", "编号", "信件编号", "受理编号", "工单编号", "流水号", "件编号", "办件编号", "编号/流水号"], [("编号", "身份")], pool=h_clean)
    m["url"] = pick(["链接", "原文链接", "详情链接", "url", "URL", "网页链接"], [("链接", "")])
    m["city_cell"] = pick(["城市", "地市", "所属城市", "城市名称", "所在市", "所属地市"], [("地市", "")])
    return m


def parse_date_v2(v) -> str | None:
    if v is None or v == "":
        return None
    if isinstance(v, dt.datetime):
        d = v.date()
    elif isinstance(v, dt.date):
        d = v
    elif isinstance(v, (int, float)) and not isinstance(v, bool):
        fv = float(v)
        if 20000 <= fv <= 50000:
            try:
                d = (dt.datetime(1899, 12, 30) + dt.timedelta(days=fv)).date()
            except Exception:
                return None
        elif 946684800 <= fv <= 1924992000:
            try:
                d = dt.datetime.fromtimestamp(fv).date()
            except Exception:
                return None
        elif 946684800000 <= fv <= 1924992000000:
            try:
                d = dt.datetime.fromtimestamp(fv / 1000.0).date()
            except Exception:
                return None
        else:
            return None
    else:
        s = str(v).strip()
        m8 = re.fullmatch(r"((?:19|20)\d{2})(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])", s)
        if m8:
            try:
                d = dt.date(int(m8.group(1)), int(m8.group(2)), int(m8.group(3)))
            except ValueError:
                return None
        elif re.fullmatch(r"\d{10}(\d{3})?", s):
            try:
                fv = int(s) / (1000.0 if len(s) == 13 else 1.0)
                d = dt.datetime.fromtimestamp(fv).date()
            except Exception:
                return None
        else:
            m = re.search(r"((?:19|20)\d{2})\s*[-/年\.]\s*(\d{1,2})\s*[-/月\.]\s*(\d{1,2})", s)
            if not m:
                return None
            try:
                d = dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
            except ValueError:
                return None
    if not (dt.date(1995, 1, 1) <= d <= dt.date(2026, 12, 31)):
        return None
    return d.isoformat()


def main():
    t0 = time.time()
    p1_state = json.loads((W / "processor_state.json").read_text(encoding="utf-8"))
    targets = [rel for rel, fs in sorted(p1_state["per_file"].items()) if int(fs.get("dropped_invalid_date") or 0) > 0]
    print(f"PASS2 targets files: {len(targets)}", flush=True)

    # Preload pass-1 hashes for global cross-pass dedupe
    seen_cd = set()
    body_hash_dates = defaultdict(list)
    pq_files = sorted(P1_OUT.rglob("part_*.parquet"))
    for p in pq_files:
        t = pq.read_table(str(p), columns=["content_date_hash", "norm_body_hash", "post_date"])
        for cd, nb, pd_s in zip(t["content_date_hash"].to_pylist(), t["norm_body_hash"].to_pylist(), t["post_date"].to_pylist()):
            if cd:
                seen_cd.add(cd)
            if nb and pd_s:
                try:
                    body_hash_dates[nb].append(dt.date.fromisoformat(pd_s))
                except Exception:
                    pass
    print(f"PASS2 preloaded pass1 unique cd hashes: {len(seen_cd)}", flush=True)

    state = json.loads(P2_STATE.read_text(encoding="utf-8")) if P2_STATE.exists() else {"done": [], "per_file": {}}
    done = set(state["done"])
    # On resume, reload pass-2 written hashes as well
    if done:
        for p in P2_OUT.rglob("part_*.parquet"):
            t = pq.read_table(str(p), columns=["content_date_hash", "norm_body_hash", "post_date"])
            for cd, nb, pd_s in zip(t["content_date_hash"].to_pylist(), t["norm_body_hash"].to_pylist(), t["post_date"].to_pylist()):
                if cd:
                    seen_cd.add(cd)
                if nb and pd_s:
                    try:
                        body_hash_dates[nb].append(dt.date.fromisoformat(pd_s))
                    except Exception:
                        pass

    per_file = dict(state.get("per_file", {}))
    file_results = dict(p1_state.get("per_file", {}))
    batch_id = "p92_local_hist_pass2_" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d")
    schema = P1.ARROW_SCHEMA
    clean_plain = P1.clean_plain

    def hb_write(state_s, i, cur=""):
        tmp = P2_HB.with_suffix(".tmp")
        tmp.write_text(json.dumps({
            "state": state_s, "pid": os.getpid(), "at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "files_done_total": len(done), "files_target_total": len(targets), "current_file": cur,
            "p2_new_written_cumulative": sum(int(v.get("new_unique_candidates_written") or 0) for v in per_file.values()),
            "elapsed_s": round(time.time() - t0, 1),
        }, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, P2_HB)

    tf = tarfile.open(str(W / "local_xlsx_stream.tar"), "r")
    member_map = {m.name: m for m in tf.getmembers() if m.isfile()}

    for idx, rel in enumerate(targets, 1):
        if rel in done:
            continue
        hb_write("RUNNING", idx, rel)
        m = member_map.get(rel)
        fs = Counter()
        writer = None
        wb = None
        try:
            raw = tf.extractfile(m).read() if m else b""
            fsha = hashlib.sha256(raw).hexdigest()
            parent_slug = re.sub(r"[^0-9A-Za-z\u4e00-\u9fff]+", "_", Path(rel).parent.name)[:30]
            src_slug = re.sub(r"[^0-9A-Za-z\u4e00-\u9fff]+", "_", Path(rel).stem)[:40]
            source_id = f"local_file__{parent_slug}_{src_slug}_{fsha[:8]}"
            source_dir = P2_OUT / hashlib.sha256((source_id + "_pass2").encode()).hexdigest()[:16]
            path_city_id, path_city_name, path_prov = P1.infer_city_from_path(rel)

            wb = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
            del raw
            for ws in wb.worksheets:
                rows_iter = ws.iter_rows(values_only=True)
                hdr = None
                hdr_map = None
                pending = []

                def flush_pending():
                    if not pending:
                        return
                    cds = [x["cd"] for x in pending]
                    ph = HI.contains_content_date(cds)
                    for x, is_hist in zip(pending, ph):
                        fs["pass2_raw_mapped_rows"] += 1
                        if not x["body"] or len(x["body"]) < 10:
                            fs["pass2_drop_short_body"] += 1
                            continue
                        if not x["post_date"]:
                            fs["pass2_still_invalid_date"] += 1
                            continue
                        if is_hist:
                            fs["pass2_hist_dup"] += 1
                            continue
                        cd = x["cd"]
                        if cd in seen_cd:
                            fs["pass2_already_in_pass1_or_p2"] += 1
                            continue
                        nb = x["nb"]
                        is_cross = False
                        if nb:
                            try:
                                d0 = dt.date.fromisoformat(x["post_date"])
                                for d1 in body_hash_dates.get(nb, []):
                                    if abs((d0 - d1).days) <= 7:
                                        is_cross = True
                                        break
                            except Exception:
                                pass
                        if is_cross:
                            fs["pass2_cross_text_dup"] += 1
                            continue

                        tm, ti = P1.privacy_guard.redact_and_check(x["title"])
                        bm, bi = P1.privacy_guard.redact_and_check(x["body"])
                        rm, ri = P1.privacy_guard.redact_and_check(x["reply"] or "")
                        dm, di = P1.privacy_guard.redact_and_check(x["dept"] or "")
                        if not (ti["pass"] and bi["pass"] and ri["pass"] and di["pass"]):
                            fs["pass2_pii_quar"] += 1
                            qdir = W / "quarantine_masked"
                            qdir.mkdir(exist_ok=True)
                            with (qdir / "pass2_quarantine.jsonl").open("a", encoding="utf-8") as qf:
                                qf.write(json.dumps({"source_file": rel, "sheet": ws.title, "row_idx": x["row_no"], "title_masked": tm, "reason": "residual_pii_regex"}, ensure_ascii=False) + "\n")
                            continue

                        seen_cd.add(cd)
                        if nb:
                            body_hash_dates[nb].append(dt.date.fromisoformat(x["post_date"]))
                        ik = P1.sha256_hex("content_date|" + cd)
                        rec_id = "rec_" + P1.sha256_hex("rec|" + ik)[:32]
                        msg_id = "msg_" + P1.sha256_hex("msg|" + ik)[:32]
                        cid = x["city_cid"] or path_city_id
                        cname = CITY289[cid]["city_name"] if cid else (x["city_cell_text"] or path_city_name)
                        prov = CITY289[cid]["province"] if cid else path_prov
                        ms = "MATCHED_289_REPORT_CITY" if cid else "PATH_OR_COLUMN_UNMAPPED_TO_289"
                        rd, pd_s = x["reply_date"], x["post_date"]
                        eff_days, eff_st = None, "NO_VALID_REPLY_DATE"
                        if rd and pd_s:
                            try:
                                dd = (dt.date.fromisoformat(rd) - dt.date.fromisoformat(pd_s)).days
                                if dd >= 0:
                                    eff_days, eff_st = dd, "OK"
                                else:
                                    eff_st = "NEGATIVE_INTERVAL"
                            except Exception:
                                pass
                        row_out = {
                            "schema_version": "rads-phase9-standard-message-1.0.0",
                            "message_id": msg_id, "record_id": rec_id, "record_key": ik,
                            "identity_key": ik, "identity_key_type": "content_date_sha256",
                            "source_id": source_id, "platform_id": ("local_xlsx_url:" + x["url_host"]) if x["url_host"] else "local_xlsx_unlabeled_platform",
                            "platform_key": source_id, "external_id": x["external_id"] or cd[:24],
                            "source_url": x["source_url"] or "",
                            "source_file_locator": f"{rel}#{ws.title}!row{x['row_no']}", "file_sha256": fsha,
                            "title_masked": tm, "content_masked": bm, "reply_masked": rm or None,
                            "title": tm, "content": bm, "reply": rm or None,
                            "department_masked": dm or None, "reply_unit": dm or None, "dept": dm or None,
                            "post_date": pd_s, "post_time": x["post_time"], "reply_date": rd, "first_reply_date": rd,
                            "response_efficiency_days": eff_days, "first_reply_interval_days": eff_days,
                            "response_efficiency_status": eff_st,
                            "response_efficiency_basis": "calendar_days_reply_date_minus_post_date_masked_candidate",
                            "province": prov, "city": cname, "reporting_city_id": cid,
                            "mapping_status": ms, "valid_for_city": bool(cid),
                            "ctype_raw": x["category"], "category": x["category"], "platform_status_raw": None,
                            "dataset_origin": "local_uningested_xlsx_pass2_date_recovery", "in_historical": False, "in_new_source": True,
                            "is_canonical_in_candidates": True, "synthetic": False, "text_values_are_masked": True,
                            "masked_text_rule_version": str(bi.get("rules_version") or "phase2-privacy-v0.2.2"),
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
                        nonlocal writer
                        if writer is None:
                            writer = P1.ShardWriter(source_dir, source_id, 10000)
                        writer.write_row(row_out)
                        fs["new_unique_candidates_written"] += 1
                    pending.clear()

                for r_idx, row_vals in enumerate(rows_iter, 1):
                    if row_vals is None or all(v is None for v in row_vals):
                        continue
                    if hdr is None:
                        cand_hdr = [str(v).strip() if v is not None else "" for v in row_vals]
                        joined = "|".join(cand_hdr)
                        if any(k in joined for k in ("内容", "标题", "来信", "留言", "信访", "主题", "诉求")) and len(joined) < 500:
                            hdr = cand_hdr
                            hdr_map = map_headers_v2(hdr)
                    # skip header rows repeated inside file
                    if hdr_map is None or hdr_map["body"] is None:
                        continue
                    row_str_first = str(row_vals[0] or "").strip()
                    if row_str_first in ("编号", "序号", "信访件编号") and hdr_map.get("body") is not None and clean_plain(row_vals[hdr_map["body"]]) in ("内容", "留言内容", "来信内容"):
                        continue

                    def gv(k):
                        ic = hdr_map.get(k)
                        return row_vals[ic] if (ic is not None and ic < len(row_vals)) else None

                    body_s = clean_plain(gv("body"))
                    if len(body_s) < 10:
                        continue  # only recover rows dropped previously for date issues; short/empty body handled identically in pass 1
                    title_s = clean_plain(gv("title"))
                    reply_s = clean_plain(gv("reply"))
                    pd_s = parse_date_v2(gv("post_date"))
                    if pd_s:
                        fs["date_recovered_ok"] += 1
                    rd_s = parse_date_v2(gv("reply_date"))
                    url_s = clean_plain(gv("url"))
                    if not url_s.startswith("http"):
                        url_s = ""
                    url_host = re.match(r"https?://([^/:]+)", url_s).group(1) if url_s and re.match(r"https?://([^/:]+)", url_s) else ""
                    cc_txt = clean_plain(gv("city_cell"))
                    cc_cid = None
                    if cc_txt:
                        cc = re.sub(r"\s+", "", cc_txt)
                        for al, (cid_c, cn_c, _) in P1.ALIAS_MAP.items():
                            if cc == al or cc == cn_c:
                                cc_cid = cid_c
                                break
                    cd_hex = P1.content_date_hash_v2(title_s, body_s, pd_s or "")
                    ch_hex = P1.content_hash_phase1(title=title_s, body=body_s, reply_body=reply_s, department_raw=clean_plain(gv("dept")),
                                                     message_date=pd_s, reply_date=rd_s, raw_category=clean_plain(gv("category")))
                    nb_hex = P1.normalized_body_hash(body_s)
                    post_time_s = gv("post_date").strftime("%Y-%m-%d %H:%M:%S") if isinstance(gv("post_date"), dt.datetime) and (gv("post_date").hour or gv("post_date").minute) else None
                    pending.append({
                        "cd": cd_hex, "ch": ch_hex, "nb": nb_hex, "title": title_s, "body": body_s, "reply": reply_s,
                        "dept": clean_plain(gv("dept")), "post_date": pd_s, "reply_date": rd_s, "post_time": post_time_s,
                        "category": clean_plain(gv("category")), "external_id": clean_plain(gv("external_id"))[:80],
                        "source_url": url_s, "url_host": url_host, "city_cid": cc_cid, "city_cell_text": cc_txt, "row_no": r_idx,
                    })
                    if len(pending) >= 2000:
                        flush_pending()
                flush_pending()
            wb.close()
            wb = None
        except Exception as e:
            fs["pass2_error"] = f"{type(e).__name__}: {str(e)[:180]}"
        finally:
            if writer is not None:
                writer.close()

        per_file[rel] = dict(fs)
        done.add(rel)
        tmp_s = P2_STATE.with_suffix(".tmp")
        tmp_s.write_text(json.dumps({"done": sorted(done), "per_file": per_file}, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp_s, P2_STATE)

    tf.close()
    # Build combined canonical verification across pass1 + pass2
    all_new_p2 = sum(int(v.get("new_unique_candidates_written") or 0) for v in per_file.values())
    all_p1 = sum(int(v.get("new_unique_candidates_written") or 0) for v in p1_state["per_file"].values())

    # Verify uniqueness of content_date_hash across combined parquet shards and label flags
    combined_cd_seen = set()
    combined_rows = 0
    non_pending_label_rows = 0
    stats_true_rows = 0
    for base_dir in (P1_OUT, P2_OUT):
        for p in sorted(base_dir.rglob("part_*.parquet")):
            t = pq.read_table(str(p), columns=["content_date_hash", "classification_status", "statistics_eligible"])
            for cd, ls, st in zip(t["content_date_hash"].to_pylist(), t["classification_status"].to_pylist(), t["statistics_eligible"].to_pylist()):
                combined_rows += 1
                if cd in combined_cd_seen:
                    non_pending_label_rows += -0  # counted below separately
                combined_cd_seen.add(cd)
                if ls != "PENDING_ANNOTATION":
                    non_pending_label_rows += 1
                if st is True:
                    stats_true_rows += 1
    unique_cd_count = len(combined_cd_seen)
    summary = {
        "status": "COMPLETED", "finished_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "pass1_new_candidates": all_p1, "pass2_recovered_new_candidates": all_new_p2,
        "pass1_plus_pass2_sum": all_p1 + all_new_p2,
        "combined_parquet_rows": combined_rows,
        "combined_unique_content_date_hashes": unique_cd_count,
        "duplicate_cd_across_combined": combined_rows - unique_cd_count,
        "non_pending_annotation_rows": non_pending_label_rows,
        "statistics_eligible_true_rows": stats_true_rows,
        "p2_output_dir": str(P2_OUT), "p1_output_dir": str(P1_OUT),
        "per_file_p2": per_file,
    }
    P2_SUMMARY.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_h = P2_HB.with_suffix(".tmp")
    tmp_h.write_text(json.dumps({"state": "COMPLETED", "at": summary["finished_at"], "pass1_new": all_p1, "pass2_new": all_new_p2, "combined_unique_cd": unique_cd_count, "combined_rows": combined_rows}, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_h, P2_HB)
    print("PASS2 COMPLETE:", json.dumps({k: summary[k] for k in ("pass1_new_candidates", "pass2_recovered_new_candidates", "combined_parquet_rows", "combined_unique_content_date_hashes")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
