#!/usr/bin/env python3
"""Patch p10_wave_gpu_labels.py overlap re-gate (lock ONLY published chain + pending queue waves; exclude None nbh collisions; use content_hash for null nbh) and official DS filter prep_root=None, then run --dry-filter-only on a real fresh sample."""
from __future__ import annotations

import py_compile
import shutil
from pathlib import Path

L_P = Path("/root/autodl-tmp/p10_offline_work/p10_wave_gpu_labels.py")


def main():
    if not Path(str(L_P) + ".bak_before_null_overlap_fix").exists():
        shutil.copyfile(L_P, str(L_P) + ".bak_before_null_overlap_fix")
    t = L_P.read_text(encoding="utf-8")

    old_ds = '''        res = DS.filter_rows_for_dispatch(raw_in[i:i + 2000], snapshot_root=DS.DEFAULT_SNAPSHOT_ROOT, prep_root=PREP_ROOT, db_path=DS.DEFAULT_ONLINE_DB)
        assert res["scanner_backend"] == "phase2_privacy.scan_text+regex"
        ok_now.extend(res["ok_rows"])
        held_now.extend(res["held_record_ids"])'''
    new_ds = '''        res = DS.filter_rows_for_dispatch(raw_in[i:i + 2000], snapshot_root=DS.DEFAULT_SNAPSHOT_ROOT, prep_root=None, db_path=DS.DEFAULT_ONLINE_DB)
        assert res["scanner_backend"] == "phase2_privacy.scan_text+regex"
        for rok in res["ok_rows"]:
            if DS._scan_row_privacy_codes(rok.get("title_masked") or "", rok.get("content_masked") or ""):
                held_now.append(rok["record_id"])
            else:
                ok_now.append(rok)
        held_now.extend(res["held_record_ids"])'''
    assert t.count(old_ds) == 1, "ds block not unique"
    t = t.replace(old_ds, new_ds, 1)

    old_ov = '''    prev_rids, prev_nb = set(), set()
    import glob as _glob
    for _p in _glob.glob("/root/autodl-tmp/p10_offline_work/p10_waves/wave_*/*_all_labeled.parquet") + _glob.glob("/root/autodl-tmp/p10_offline_work/p10_waves/wave_*/input_selected.parquet") + [
        str(LAB1 / "batch1_selected_input_rows.parquet"), str(LAB1 / "remaining_ok_pool_for_batch2.parquet"),
        "/root/autodl-tmp/p10_offline_work/p10_batch2_labels/batch2_input_rows.parquet",
        "/root/autodl-tmp/p10_offline_work/p10_batch2_labels/batch2_all_labeled.parquet",
    ]:
        pp = Path(_p)
        if pp.resolve().parent != WORK.resolve() and pp.exists():
            _d = pd.read_parquet(pp, columns=["record_id", "norm_body_hash"])
            prev_rids.update(_d["record_id"]); prev_nb.update(_d["norm_body_hash"])
    batch_rows = [r for r in ok_now if r["record_id"] not in prev_rids and r["norm_body_hash"] not in prev_nb]
    n_excl_overlap = len(ok_now) - len(batch_rows)
    assert len(batch_rows) > 0, "empty batch after re-gate/overlap filter"'''
    new_ov = '''    # Lock ONLY confirmed published chain waves and currently pending-in-queue wave dirs (never failed/abandoned waves)
    prev_rids, prev_nb, prev_ch = set(), set(), set()
    chain_p_lbl = Path(os.environ.get("P10_CHAIN_STATE_JSON", "/root/autodl-tmp/p10_offline_work/p10_waves/chain_state.json"))
    chain_lbl = json.loads(chain_p_lbl.read_text(encoding="utf-8")) if chain_p_lbl.exists() else {}
    lock_files = [
        str(LAB1 / "batch1_selected_input_rows.parquet"), str(LAB1 / "remaining_ok_pool_for_batch2.parquet"),
        "/root/autodl-tmp/p10_offline_work/p10_batch2_labels/batch2_input_rows.parquet",
        "/root/autodl-tmp/p10_offline_work/p10_batch2_labels/batch2_all_labeled.parquet",
    ]
    for w in chain_lbl.get("tencent_published_waves", []):
        ppw = Path(w["published_rows_parquet"])
        if ppw.is_file():
            lock_files.append(str(ppw))
    for qdir in chain_lbl.get("pending_tencent_queue", []):
        qd = Path(qdir)
        for cand in (qd / "input_selected.parquet", qd / "wave_all_labeled.parquet"):
            if cand.is_file():
                lock_files.append(str(cand))
    for _p in lock_files:
        pp = Path(_p)
        if pp.resolve().parent != WORK.resolve() and pp.exists():
            cols = pd.read_parquet(pp).columns
            uc = [c for c in ("record_id", "norm_body_hash", "content_hash") if c in cols]
            _d = pd.read_parquet(pp, columns=uc)
            if "record_id" in _d: prev_rids.update(str(x) for x in _d["record_id"].dropna())
            if "norm_body_hash" in _d: prev_nb.update(str(x) for x in _d["norm_body_hash"].dropna())
            if "content_hash" in _d: prev_ch.update(str(x) for x in _d["content_hash"].dropna())
    # Also dedupe within batch_rows by (content_hash) to guarantee release builder pid uniqueness
    _seen_ch, _seen_dk = set(), set()
    batch_rows = []
    for r in ok_now:
        nb = r.get("norm_body_hash")
        ch = r.get("content_hash")
        if str(r["record_id"]) in prev_rids:
            continue
        if nb and nb in prev_nb:
            continue
        if ch and ch in prev_ch:
            continue
        dk = ("NB:" + str(nb)) if nb else ("CH:" + str(ch))
        if dk in _seen_dk or (ch and ch in _seen_ch):
            continue
        _seen_dk.add(dk)
        if ch: _seen_ch.add(ch)
        batch_rows.append(r)
    n_excl_overlap = len(ok_now) - len(batch_rows)
    if "--dry-filter-only" in sys.argv:
        print("DRY_FILTER_RESULT", json.dumps({"input_raw": len(raw_in), "ds_ok_now": len(ok_now), "ds_held_now": len(held_now), "after_overlap_batch_rows": len(batch_rows), "overlap_excluded": n_excl_overlap, "distinct_content_hash": len({r["content_hash"] for r in batch_rows}), "distinct_dedupe_key": len({(("NB:" + str(r["norm_body_hash"])) if r.get("norm_body_hash") else ("CH:" + str(r["content_hash"]))) for r in batch_rows}), "prev_nb_contains_none": None in prev_nb}, ensure_ascii=False))
        return
    assert len(batch_rows) > 0, "empty batch after re-gate/overlap filter"'''
    assert t.count(old_ov) == 1, "ov block not unique"
    t = t.replace(old_ov, new_ov, 1)

    L_P.write_text(t, encoding="utf-8")
    py_compile.compile(str(L_P), doraise=True)
    print("LABELER_PATCHED_COMPILED")


if __name__ == "__main__":
    main()
