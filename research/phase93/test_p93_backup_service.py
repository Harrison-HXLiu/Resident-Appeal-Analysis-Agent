"""Offline positive/negative unit tests for p93_backup_service (zero network, temp dirs)."""
import json, sqlite3, tempfile, time
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p93_backup_service as B

with tempfile.TemporaryDirectory() as td:
    td = Path(td)
    src = td / "crawl_state.sqlite"
    c = sqlite3.connect(str(src))
    c.execute("CREATE TABLE http_audit (id INTEGER PRIMARY KEY)")
    c.execute("CREATE TABLE msg_records (record_id TEXT)")
    for i in range(10):
        c.execute("INSERT INTO http_audit(id) VALUES (?)", (i,))
    c.execute("INSERT INTO msg_records VALUES ('r1')")
    c.commit()
    c.close()

    dst = td / "backups"
    # Negative 1: floor above available disk -> refuses cleanly, writes nothing
    neg = B.run_backup_once(src, dst, min_free_gib=10 ** 9, keep_n=4)
    assert neg["ok"] is False and neg["reason"] == "DISK_FREE_BELOW_FLOOR"
    assert list(dst.glob("*.sqlite")) == []

    # Positive 1: creates verified backup
    r1 = B.run_backup_once(src, dst, min_free_gib=0.0, keep_n=2)
    assert r1["ok"] is True and r1["quick_check"] == "ok" and r1["table_counts"]["http_audit"] == 10
    v = sqlite3.connect(r1["backup_path"])
    assert v.execute("PRAGMA quick_check").fetchone()[0] == "ok"
    v.close()

    # Rotate 3 more backups -> keep_n=2 enforced, old pruned with their manifests
    time.sleep(1.05)
    B.run_backup_once(src, dst, min_free_gib=0.0, keep_n=2)
    time.sleep(1.05)
    r4 = B.run_backup_once(src, dst, min_free_gib=0.0, keep_n=2)
    assert r4["ok"] is True
    bks = list(dst.glob("crawl_state_backup_*.sqlite"))
    mfs = list(dst.glob("crawl_state_backup_*.manifest.json"))
    assert len(bks) == 2, f"expected 2 kept backups, got {len(bks)}"
    assert len(mfs) == 2, f"expected 2 kept manifests, got {len(mfs)}"
    # No leftover tmp files
    assert not list(dst.glob("*.tmp"))

print("ALL P93 BACKUP SERVICE OFFLINE TESTS PASSED (positive + negative floor guard, quick_check, rotation pruning, zero network)")
