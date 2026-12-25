import sqlite3, types, sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import official_global_collector_lab as GC  # noqa: E402


def main():
    assert GC.MIN_INTERVAL_S == 12.65, GC.MIN_INTERVAL_S
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, priority REAL, status TEXT, added_at TEXT, msg_source_key TEXT)")
    con.execute("CREATE TABLE p94_band_members(queue_url TEXT PRIMARY KEY, band_no INTEGER, category TEXT, assigned_epoch REAL)")
    # make turn a band-145 turn (not every-10th host rotation turn)
    # many high-host_done normal details on www.beijing.gov.cn (host_done high) and 1 low host_done new detail (host_done=0)
    for i in range(50):
        u = f"https://www.newhost{i}.gov.cn/d/1"
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (u, "msg_detail", 725.0, "DONE_MSG_DETAIL" if False else "DONE", f"old{i}", None))
    # add a PENDING detail on newhost0 with host_done=50 vs priority detail on beijing with host_done=0 (if prio flag missing, newhost wins if its host_done smaller)
    con.execute("DELETE FROM queue WHERE url LIKE 'https://www.newhost%'")
    for i in range(50):
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (f"https://www.beijing.gov.cn/done{i}", "msg_detail", 725.0, "DONE", "x", "bj"))
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (f"https://www.otherhost{i}.gov.cn/done0", "msg_detail", 725.0, "DONE", "x", None))
    u_bj = "https://www.beijing.gov.cn/prio_detail"
    u_ot = "https://www.otherhost0.gov.cn/pending_detail"
    con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (u_bj, "msg_detail", 725.0, "PENDING", "100", "p10_bj_xjxd"))
    con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (u_ot, "msg_detail", 725.0, "PENDING", "200", "other"))
    con.commit()

    fake_db = types.SimpleNamespace(con=con)
    # find a turn where band 145 is chosen and not %10==9: loop turns until picked in (u_bj, u_ot)
    fake = types.SimpleNamespace(db=fake_db, _sched_turn=1, _band_last_picked={}, https_hosts=set())

    # Case 1: no prio tag -> otherhost (host_done 1? both hosts: beijing host_done=51, otherhost0 host_done=1 -> otherhost picked)
    picked_normal = None
    for _ in range(20):
        r = GC.GlobalCollector._next_task_row(fake)
        if r["url"] in (u_bj, u_ot):
            picked_normal = r["url"]
            break
    assert picked_normal == u_ot, f"expected host_done-balanced otherhost without tag, got {picked_normal}"

    # Case 2: tag u_bj as prio_2026_detail -> u_bj must be picked first even with higher host_done
    con.execute("INSERT OR REPLACE INTO p94_band_members VALUES (?,?,?,?)", (u_bj, 145, "prio_2026_detail", 1.0))
    con.commit()
    fake2 = types.SimpleNamespace(db=fake_db, _sched_turn=1, _band_last_picked={}, https_hosts=set())
    picked_tagged = None
    for _ in range(20):
        r = GC.GlobalCollector._next_task_row(fake2)
        if r["url"] in (u_bj, u_ot):
            picked_tagged = r["url"]
            break
    assert picked_tagged == u_bj, f"expected tagged beijing detail picked despite higher host_done, got {picked_tagged}"
    print("test_p10_next_task_prio PASSED (MIN_INTERVAL_S unchanged=12.65, host_done default preserved, prio tag anti-starvation works)")


if __name__ == "__main__":
    main()
