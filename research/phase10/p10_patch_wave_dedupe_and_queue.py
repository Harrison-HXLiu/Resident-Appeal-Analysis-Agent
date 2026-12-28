#!/usr/bin/env python3
"""Patch B3W select_and_gate (NULL norm_body_hash fallback, low-info placeholder filter, privacy recovery sidecar overrides) and engine (persistent pending queue, content_hash exclusion, failed/aborted wave exclusion)."""
from __future__ import annotations

import py_compile
import shutil
from pathlib import Path

B3W_P = Path("/root/autodl-tmp/p10_offline_work/p10_batch3_labels/p10_batch3_autodl_watcher.py")
ENG_P = Path("/root/autodl-tmp/p10_offline_work/p10_continuous_wave_engine.py")


NEW_SELECT = '''def select_and_gate(off289_set, hist_hashes):
    used_rids, used_nb, used_ch = set(), set(), set()
    prior_files = (
        [B1 / "batch1_selected_input_rows.parquet", B1 / "remaining_ok_pool_for_batch2.parquet", B1 / "batch1_all_labeled.parquet"]
        + [B2 / "batch2_input_rows.parquet", B2 / "batch2_all_labeled.parquet"]
        + sorted(B1.glob("*held*.parquet"))
    )
    for fp in prior_files:
        if fp.exists():
            cols = pd.read_parquet(fp).columns
            usec = [c for c in ("record_id", "norm_body_hash", "content_hash") if c in cols]
            if usec:
                d = pd.read_parquet(fp, columns=usec)
                if "record_id" in d: used_rids.update(str(x) for x in d["record_id"].dropna())
                if "norm_body_hash" in d: used_nb.update(str(x) for x in d["norm_body_hash"].dropna())
                if "content_hash" in d: used_ch.update(str(x) for x in d["content_hash"].dropna())

    # Non-destructive privacy-resanitized text overrides (only rows that passed official filter zero residual codes)
    ov_map = {}
    if OVERRIDES_P.exists():
        odf = pd.read_parquet(OVERRIDES_P)
        for r in odf.to_dict("records"):
            rid = str(r["record_id"])
            if rid not in used_rids:
                ov_map[rid] = r

    today_bj = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=8)).strftime("%Y-%m-%d")
    import sqlite3
    con = sqlite3.connect("file:/ssd/rads_phase91/online_crawl/crawl_state.sqlite?mode=ro", uri=True, timeout=60)
    con.execute("PRAGMA query_only=ON")
    qrows = con.execute(
        "SELECT r.record_id, r.msg_source_key, r.content_date_hash, r.norm_body_hash, r.post_date, r.has_reply, r.detail_enriched, "
        "r.city_id, r.city_name, r.province, r.first_saved_at, c.city_id, r.external_id, r.detail_url, r.masked_json "
        "FROM msg_records r LEFT JOIN msg_source_cfg c ON c.source_key=r.msg_source_key "
        "WHERE r.in_clean_candidates=1 AND in_historical=0 AND r.post_date >= ? AND r.post_date <= ? AND r.city_id IS NOT NULL",
        ("2026-01-01", today_bj),
    ).fetchall()
    con.close()

    new_cands = {}
    skip = collections.Counter()
    skip["recovery_overrides_applied_pre_gate"] = 0
    for r in qrows:
        rid, sk, cdh, nbh, pd_s, hr, den, cid, cn, prov, fsa, scid, ext, du, mj_s = r
        rid_s = str(rid)
        if rid_s in used_rids:
            skip["prior_batch_rid_overlap"] += 1
            continue
        is_ov = rid_s in ov_map
        cid = str(cid)
        if cid not in off289_set:
            skip["city_not_in_official_289"] += 1
            continue
        if scid and str(scid) != cid and str(scid) in off289_set:
            skip["source_city_conflict"] += 1
            continue
        try:
            pd_norm = datetime.date.fromisoformat(pd_s).isoformat()
        except Exception:
            skip["bad_date"] += 1
            continue

        mj = json.loads(mj_s)
        if is_ov:
            ov = ov_map[rid_s]
            tm = str(ov["title_masked"] or "")
            cm = str(ov["content_masked"] or "")
            reply_m = ov.get("reply_masked")
            ch = str(ov["content_hash"])
            cdh_use = str(ov.get("content_date_hash") or cdh)
            nbh_use = None  # Force content_hash dedupe key for recovered rows to be exact-text based
            skip["recovery_overrides_applied_pre_gate"] += 1
        else:
            tm = str(mj.get("title_masked") or mj.get("title") or "")
            cm = str(mj.get("content_masked") or mj.get("content") or "")
            rd_s = mj.get("reply_date")
            reply_m = mj.get("reply_masked") if mj.get("reply_masked") is not None else mj.get("reply")
            ch = mj.get("content_hash")
            cdh_use = cdh
            nbh_use = nbh

        body_s = cm.strip()
        cjk_after_strip_placeholders = len(re.findall(r"[\\u4e00-\\u9fff]", re.sub(r"\\[[^\\]]*\\]", "", body_s)))
        if len(body_s) < 20 or re.fullmatch(r"[0-9a-fA-F]{16,64}", body_s):
            skip["short_or_id_body"] += 1
            continue
        if cjk_after_strip_placeholders < 8:
            skip["low_info_placeholder_body"] += 1
            continue
        if (not is_ov and nbh_use and nbh_use in used_nb) or (ch and ch in used_ch):
            skip["prior_batch_body_or_ch_overlap"] += 1
            continue
        if not ch or ch in hist_hashes:
            skip["content_hash_hist"] += 1
            continue
        rd_s = mj.get("reply_date")
        try:
            rd_norm = datetime.date.fromisoformat(str(rd_s)[:10]).isoformat() if rd_s else None
        except Exception:
            rd_norm = None
        rec = {
            "record_id": rid_s, "message_id": str(mj.get("message_id") or rid), "external_id": str(ext or ""),
            "msg_source_key": str(sk), "source_url": str(du or ""),
            "platform_id": urllib.parse.urlparse(du or mj.get("source_url") or "").hostname or "online",
            "content_date_hash": cdh_use, "norm_body_hash": nbh_use, "content_hash": ch,
            "post_date": pd_norm, "reply_date": rd_norm, "has_reply": 1 if reply_m else 0,
            "detail_enriched": int(den or 0), "city_id": cid, "city_name": cn or "", "province": prov or "",
            "title_masked": tm, "content_masked": cm,
            "dept_masked": str(mj.get("department_masked") or mj.get("dept") or ""),
            "category_raw": str(mj.get("category") or mj.get("ctype_raw") or ""),
            "first_saved_at": str(fsa or ""), "input_content_hash": DS.content_sha256(tm, cm),
            "recovery_text_override": 1 if is_ov else 0,
        }
        # Null norm_body_hash (short bodies <40 normalized chars) MUST fall back to exact content_hash key, never None
        dedupe_key = ("NB:" + str(nbh_use)) if nbh_use else ("CH:" + str(ch))
        key_sort = (-int(rec["detail_enriched"] == 1), -int(rec["has_reply"]), -min(len(body_s), 4000), rec["first_saved_at"], rec["record_id"])
        prev = new_cands.get(dedupe_key)
        if prev is None or key_sort < prev[0]:
            new_cands[dedupe_key] = (key_sort, rec)

    cands = [v[1] for v in new_cands.values()]
    ok_all, held_ids = [], set()
    # Official unmodified filter: snapshot_root default + live DB nonclean; prep_root=None so external-API prep hold lists don't re-block locally resanitized rows
    for i in range(0, len(cands), 2000):
        res = DS.filter_rows_for_dispatch(cands[i:i + 2000], snapshot_root=DS.DEFAULT_SNAPSHOT_ROOT, prep_root=None, db_path=DS.DEFAULT_ONLINE_DB)
        assert res["scanner_backend"] == "phase2_privacy.scan_text+regex"
        ok_batch = res["ok_rows"]
        # Extra explicit double check on resanitized/incoming text zero residual codes
        for row_ok in ok_batch:
            if not DS._scan_row_privacy_codes(row_ok["title_masked"], row_ok["content_masked"]):
                ok_all.append(row_ok)
            else:
                held_ids.add(row_ok["record_id"])
        held_ids.update(res["held_record_ids"])

    def prio(r):
        p = r["post_date"]
        tier = 0 if p >= "2026-12-01" else (1 if p >= "2026-10-01" else (2 if p >= "2026-07-01" else 3))
        return (tier, -int(p.replace("-", "")), r["record_id"])

    ok_all.sort(key=prio)
    return ok_all, len(held_ids), dict(skip)
'''


def main():
    shutil.copyfile(B3W_P, str(B3W_P) + ".bak_before_nbh_fix_20261228")
    bt = B3W_P.read_text(encoding="utf-8")
    i0 = bt.index("def select_and_gate(off289_set, hist_hashes):")
    i1 = bt.index("\n\ndef main():")
    bt2 = bt[:i0] + NEW_SELECT.rstrip("\n") + bt[i1:]
    if 'OVERRIDES_P = Path(' not in bt2:
        bt2 = bt2.replace('BATCH_TRIGGER_MIN = 120', 'OVERRIDES_P = Path("/root/autodl-tmp/p10_offline_work/p10_recovery_20261228/recovered_text_overrides.parquet")\nBATCH_TRIGGER_MIN = 120', 1)
    B3W_P.write_text(bt2, encoding="utf-8")
    py_compile.compile(str(B3W_P), doraise=True)
    print("B3W_PATCHED_AND_COMPILED", flush=True)

    # Patch engine for persistent pending queue + content_hash exclusion + aborted wave non-locking
    et = ENG_P.read_text(encoding="utf-8")
    shutil.copyfile(ENG_P, str(ENG_P) + ".bak_before_queue_fix_20261228")

    # 1. wave_prior_used_pairs: lock rows ONLY for waves that are either currently awaiting publish in pending queue OR confirmed published on Tencent
    old_w = '''def wave_prior_used_pairs():
    used_rids, used_nb = set(), set()
    paths = set()
    for p in glob.glob(str(ROOT_W / "wave_*" / "input_selected.parquet")):
        # Only waves whose release build succeeded (and either await or passed publish) lock input rows; failed builds return rows to pool
        if (Path(p).parent / "WAVE_RELEASE_DONE.json").exists():
            paths.add(p)
    for p in paths:
        try:
            d = pd.read_parquet(p, columns=["record_id", "norm_body_hash"])
            used_rids.update(str(x) for x in d["record_id"].dropna())
            used_nb.update(str(x) for x in d["norm_body_hash"].dropna())
        except Exception:
            pass
    return used_rids, used_nb'''
    new_w = '''def confirmed_or_pending_wave_dirs(chain):
    ok_dirs = set()
    for w in chain.get("tencent_published_waves", []):
        p = Path(w["published_rows_parquet"]).resolve()
        ok_dirs.add(p.parent)
    for dstr in chain.get("pending_tencent_queue", []):
        ok_dirs.add(Path(dstr).resolve())
    return ok_dirs


def reconcile_pending_queue(chain):
    q = []
    for dstr in chain.get("pending_tencent_queue", []):
        wd = Path(dstr)
        if (wd / "WAVE_RELEASE_DONE.json").is_file() and not (wd / "TENCENT_PUBLISH_RESULT.json").is_file():
            if str(wd.resolve()) not in [str(Path(x).resolve()) for x in q]:
                q.append(str(wd.resolve()))
    # Also recover any orphan wave dirs built with WAVE_RELEASE_DONE.json and no ack and not excluded (survives crash between file write and chain update)
    for wd_p in sorted(ROOT_W.glob("wave_*")):
        if not wd_p.is_dir():
            continue
        if (wd_p / "WAVE_RELEASE_DONE.json").is_file() and not (wd_p / "TENCENT_PUBLISH_RESULT.json").is_file():
            if str(wd_p.resolve()) not in [str(Path(x).resolve()) for x in q] and str(wd_p.resolve()) not in chain.get("abandoned_wave_dirs", []):
                q.append(str(wd_p.resolve()))
    q.sort(key=lambda x: int(Path(x).name.split("_")[-1]) if Path(x).name.split("_")[-1].isdigit() else 999999)
    chain["pending_tencent_queue"] = q
    # Sync legacy single-pointer fields & pointer file to OLDEST unacknowledged wave (never overwrite an older pending wave)
    if q:
        oldest = Path(q[0])
        rel_done = json.loads((oldest / "WAVE_RELEASE_DONE.json").read_text(encoding="utf-8"))
        chain["awaiting_tencent_wave"] = int(rel_done["wave_id"])
        chain["awaiting_wave_dir"] = str(oldest)
        atomic_write_json(POINTER_P, {"wave_id": int(rel_done["wave_id"]), "wave_dir": str(oldest), "m_wave_published": rel_done["m_wave_published"], "queue_depth": len(q)})
    else:
        chain["awaiting_tencent_wave"] = None
        chain.pop("awaiting_wave_dir", None)
        if POINTER_P.exists():
            POINTER_P.unlink()
    atomic_write_json(CHAIN_P, chain)
    return chain


def wave_prior_used_pairs(chain):
    used_rids, used_nb, used_ch = set(), set(), set()
    ok_dirs = confirmed_or_pending_wave_dirs(chain)
    for d in ok_dirs:
        p = d / "input_selected.parquet"
        if p.exists():
            try:
                cols = list(pd.read_parquet(p).columns)
                usec = [c for c in ("record_id", "norm_body_hash", "content_hash") if c in cols]
                ddf = pd.read_parquet(p, columns=usec)
                if "record_id" in ddf: used_rids.update(str(x) for x in ddf["record_id"].dropna())
                if "norm_body_hash" in ddf: used_nb.update(str(x) for x in ddf["norm_body_hash"].dropna())
                if "content_hash" in ddf: used_ch.update(str(x) for x in ddf["content_hash"].dropna())
            except Exception:
                pass
    return used_rids, used_nb, used_ch'''
    assert et.count(old_w) == 1, "wave_prior_used_pairs block not unique"
    et2 = et.replace(old_w, new_w, 1)

    # 2. Replace the ack/awaiting block with durable pending_tencent_queue processing (no 2.5h silent loss; no overwrite of older pending wave)
    s0 = et2.index("        # 1. Handle awaiting-tencent wave ack")
    s1 = et2.index("        # 2. Pool selection on 10-min cadence")
    new_block1 = '''        # 1. Durable pending Tencent queue reconciliation & ack consumption
        chain = reconcile_pending_queue(chain)
        qdirs = chain.get("pending_tencent_queue", [])
        if qdirs:
            wd0 = Path(qdirs[0])
            wid0 = int((json.loads((wd0 / "WAVE_RELEASE_DONE.json").read_text(encoding="utf-8")))["wave_id"])
            ack_p = wd0 / "TENCENT_PUBLISH_RESULT.json"
            if ack_p.exists():
                ack = json.loads(ack_p.read_text(encoding="utf-8"))
                chain["pending_tencent_queue"] = qdirs[1:]
                if ack.get("status") == "PASS_INCREMENT_PUBLISHED_ON_TENCENT":
                    chain["tencent_published_waves"].append({
                        "wave_id": wid0,
                        "published_rows_parquet": str(wd0 / "wave_published_rows_for_pg.parquet"),
                        "labels_parquet": str(wd0 / "wave_labels_for_release.parquet"),
                    })
                    chain["last_live_pkg"] = str(wd0 / "package")
                    chain["last_live_stat_rows"] = int(ack["verified_live_stat_rows_after"])
                    chain["consecutive_errors"] = 0
                    print(f"WAVE_{wid0}_CONFIRMED_ON_TENCENT chain_stat={chain['last_live_stat_rows']} remaining_q={len(chain['pending_tencent_queue'])}", flush=True)
                else:
                    # Aborted/failed publish: its input rows are NOT locked (not added to confirmed/pending dirs); also record abandoned dir so reconcile doesn't re-add
                    chain.setdefault("abandoned_wave_dirs", []).append(str(wd0.resolve()))
                    print(f"WAVE_{wid0}_NOT_PUBLISHED status={ack.get('status')} (released back to pool, chain baseline unchanged)", flush=True)
                atomic_write_json(CHAIN_P, chain)
                time.sleep(30)
                last_poll = 0.0
                continue
            else:
                write_status({"state": "AWAITING_TENCENT_PUBLISH_ACK", "wave_id": wid0, "queue_depth": len(qdirs)})
                time.sleep(30)
                continue

'''
    et2 = et2[:s0] + new_block1 + et2[s1:]

    # 3. Fresh filter with content_hash exclusion (read used_ch from wave_prior_used_pairs 3-tuple)
    old_fresh = '''            wr, wnb = wave_prior_used_pairs()
            fresh = [r for r in ok_all if str(r["record_id"]) not in wr and r["norm_body_hash"] not in wnb]'''
    new_fresh = '''            wr, wnb, wch = wave_prior_used_pairs(chain)
            fresh = [r for r in ok_all if str(r["record_id"]) not in wr and (not r.get("norm_body_hash") or r["norm_body_hash"] not in wnb) and (not r.get("content_hash") or r["content_hash"] not in wch)]'''
    assert et2.count(old_fresh) == 1, "old_fresh line not found"
    et2 = et2.replace(old_fresh, new_fresh, 1)

    # 4. On successful release build: enqueue to pending_tencent_queue via reconcile (atomic durable) rather than single overwrite pointer
    old_tail = '''            chain["awaiting_tencent_wave"] = wave_id
            chain["awaiting_wave_dir"] = str(wd)
            chain["awaiting_since_epoch"] = time.time()
            chain["next_wave_id"] = wave_id + 1
            atomic_write_json(CHAIN_P, chain)
            atomic_write_json(wd / "AUTODL_WAVE_READY.json", rel_done)
            atomic_write_json(POINTER_P, {"wave_id": wave_id, "wave_dir": str(wd), "m_wave_published": rel_done["m_wave_published"]})
            write_status({"state": "WAVE_READY_FOR_TENCENT", "wave_id": wave_id, "m_wave": rel_done["m_wave_published"]})'''
    new_tail = '''            chain["next_wave_id"] = wave_id + 1
            atomic_write_json(wd / "AUTODL_WAVE_READY.json", rel_done)
            atomic_write_json(CHAIN_P, chain)
            chain = reconcile_pending_queue(chain)
            write_status({"state": "WAVE_READY_FOR_TENCENT", "wave_id": wave_id, "m_wave": rel_done["m_wave_published"], "pending_queue_depth": len(chain.get("pending_tencent_queue", []))})'''
    assert et2.count(old_tail) == 1, "old_tail not found"
    et2 = et2.replace(old_tail, new_tail, 1)

    # 5. On exception: do not clear pending queue or drop pointer blindly; just increment error counter and continue; add orphan dir to abandoned only if this wave failed BEFORE WAVE_RELEASE_DONE.json
    old_exc = '''            chain["consecutive_errors"] = int(chain.get("consecutive_errors") or 0) + 1
            chain["awaiting_tencent_wave"] = None
            chain.pop("awaiting_wave_dir", None)'''
    new_exc = '''            chain["consecutive_errors"] = int(chain.get("consecutive_errors") or 0) + 1
            if "wd" in locals() and not (Path(wd) / "WAVE_RELEASE_DONE.json").exists() and str(Path(wd).resolve()) not in chain.get("abandoned_wave_dirs", []):
                chain.setdefault("abandoned_wave_dirs", []).append(str(Path(wd).resolve()))'''
    assert et2.count(old_exc) == 1, "old_exc not found"
    et2 = et2.replace(old_exc, new_exc, 1)

    # Also run reconcile once immediately after chain load before while loop for crash recovery
    et2 = et2.replace("    t_start = time.time()", "    chain = reconcile_pending_queue(chain)\n    t_start = time.time()", 1)
    ENG_P.write_text(et2, encoding="utf-8")
    py_compile.compile(str(ENG_P), doraise=True)
    print("ENGINE_PATCHED_AND_COMPILED", flush=True)


if __name__ == "__main__":
    main()
