# -*- coding: utf-8 -*-
"""Unit test: staging pipeline multi_wave_published must pin to frozen release_ids and report post-freeze extras separately."""
from pathlib import Path
import sys
import types

SD = Path(__file__).resolve().parent


def test_fetch_tencent_p10_publish_summary_release_pin(monkeypatch):
    sys.path.insert(0, str(SD))
    import p10_1230_staging_pipeline as SP

    calls = []

    class FakeP:
        def __init__(self, out, rc=0):
            self.returncode = rc
            self.stdout = out
            self.stderr = ""

    def fake_run(cmd, **kw):
        cmd_s = " ".join(str(x) for x in cmd)
        # Decode base64 sql embedded in cmd
        import base64, re
        m = re.search(r"pg_scalar_stdin\.py ([A-Za-z0-9+/=]+)", cmd_s)
        b64 = m.group(1)
        sql = base64.b64decode(b64).decode("utf-8")
        calls.append(sql)
        if "GROUP BY release_id" in sql and "release_id IN" in sql:
            # Frozen subset returns only b1/b2
            return FakeP("p10-incr-b1|4271\np10-incr-b2|2241\n")
        if "GROUP BY release_id" in sql:
            return FakeP("p10-incr-b1|4271\np10-incr-b2|2241\np10-incr-wave13|30\n")
        return FakeP("6566\n")

    monkeypatch.setattr(SP.subprocess, "run", fake_run)
    r = SP.fetch_tencent_p10_publish_summary(required=True, release_ids=["p10-incr-b1", "p10-incr-b2"])
    assert r["published_increment_rows_total"] == 6512
    assert r["by_release_id"] == {"p10-incr-b1": 4271, "p10-incr-b2": 2241}
    assert r["frozen_release_ids_filter_applied"] is True
    assert r["live_pg_all_releases_total_after_freeze"] == 6566
    assert r["post_freeze_extra_live_rows_not_in_report"] == 54


if __name__ == "__main__":
    import unittest.mock as um
    class MP:
        def setattr(self, o, n, v): setattr(o, n, v)
    test_fetch_tencent_p10_publish_summary_release_pin(MP())
    print("FREEZE_RELEASE_PIN_TEST_PASS")
