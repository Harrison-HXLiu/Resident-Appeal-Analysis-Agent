# -*- coding: utf-8 -*-
import json, time
import p92_message_collector as M
import p94_scheduler_core as S
from test_p10_frontier_online_dup_not_boundary import _mk_con, _seed_source
from test_p10_cursor_and_uncertain_walk import _done_at_page


def test_scheduler_uses_new_clean_2026_not_pre2026_counts():
    con = _mk_con()
    _seed_source(con, "s_nc26", tp_hint=100)
    now = time.time()
    _done_at_page(con, "s_nc26", 1, {"new_clean": 10, "new_clean_2026": 0, "updated_existing": 0, "hist_dup": 0, "page_hist_dup": 0, "skipped_tiny_or_nodate": 0, "detail_enqueued": 0, "page_pii_quar": 0, "items_on_page": 10, "repeat_page": False}, now)
    S.process_frontier_jobs(con, M.build_list_task_spec, now)
    row = con.execute("SELECT total_new_clean FROM p94_frontier_chains WHERE source_key='s_nc26'").fetchone()
    assert int(row[0] or 0) == 0, tuple(row)
    # Legacy note without new_clean_2026 falls back to new_clean
    con2 = _mk_con()
    _seed_source(con2, "s_leg", tp_hint=100)
    _done_at_page(con2, "s_leg", 1, {"new_clean": 10, "updated_existing": 0, "hist_dup": 0, "page_hist_dup": 0, "skipped_tiny_or_nodate": 0, "detail_enqueued": 1, "page_pii_quar": 0, "items_on_page": 10, "repeat_page": False}, now)
    S.process_frontier_jobs(con2, M.build_list_task_spec, now)
    row2 = con2.execute("SELECT total_new_clean FROM p94_frontier_chains WHERE source_key='s_leg'").fetchone()
    assert int(row2[0] or 0) == 10
    con.close()
    con2.close()


def test_source_order_preingest_before_ingest():
    from pathlib import Path
    src = Path(M.__file__).read_text(encoding="utf-8")
    i_pre = src.index("stop_beyond_2026 = should_stop_past_2026(cfg, req_url, items, probe_iso, page_num)")
    i_ing = src.index("stats = self.ingest_items(items, source_key, cfg, is_list=True)")
    assert i_pre < i_ing
