# -*- coding: utf-8 -*-
"""Generic atomic PG incremental ingestion into p10_incr (production rads_research/rads_search never written).

Env:
  P10_INGEST_PARQUET       AutoDL path to published rows parquet (exact rows in release delta)
  P10_INGEST_RELEASE_ID    release_id string stamped on new rows in p10_incr
  P10_INGEST_RESULT_JSON   local JSON output path for result record
"""
from __future__ import annotations

import base64
import csv
import datetime
import hashlib
import io
import json
import os
import re
import subprocess
import time
from pathlib import Path

import jieba

NEW_RELEASE_ID = os.environ["P10_INGEST_RELEASE_ID"]
INGEST_PARQUET = os.environ["P10_INGEST_PARQUET"]
RESULT_JSON = Path(os.environ["P10_INGEST_RESULT_JSON"])
RESULT_JSON.parent.mkdir(parents=True, exist_ok=True)
AUTODL_SSH = str(Path.home() / ".rads_ctl" / "autodlssh.sh")
TC_SSH = str(Path.home() / ".rads_ctl" / "tencentssh.sh")

RI_COLS = [
    "message_id", "record_key", "release_id", "reporting_city_id", "reporting_city_name",
    "reporting_province", "reporting_region", "quarter_effective", "post_year", "post_month",
    "post_date_effective", "post_status", "reply_date_effective", "reply_status", "interval_status",
    "reply_interval_days", "department_normalized", "platform_raw", "raw_category", "observed_ctype",
    "predicted_ctype", "ctype_confidence", "v3_topic_l1_id", "v3_topic_l2_id", "l1_confidence",
    "l2_confidence", "v3_status", "v3_ctype_status", "data_quality_status", "privacy_review_status",
    "statistics_eligible", "geo_status", "duplicate_status", "canonical_message_id", "search_eligible",
]


def run_local(cmd, input_bytes=None, timeout=180):
    p = subprocess.run(cmd, input=input_bytes, capture_output=True, timeout=timeout)
    if p.returncode != 0:
        out_tail = p.stdout.decode("utf-8", "replace")[-2500:]
        err_tail = p.stderr.decode("utf-8", "replace")[-1500:]
        raise RuntimeError(f"cmd failed rc={p.returncode}: {' '.join(cmd[:6])}\nstdout_tail={out_tail}\nerr={err_tail}")
    return p.stdout


def tc_psql_scalar(sql, timeout=60):
    b64sql = base64.b64encode(sql.encode("utf-8")).decode("ascii")
    out = run_local(["bash", TC_SSH, "python3 /home/ubuntu/rads/p10_deploy/pg_scalar_stdin.py " + b64sql], timeout=timeout)
    return out.decode("utf-8", "replace").strip()


def main():
    t0 = time.time()
    remote_exp = r'''
import json, polars as pl
df = pl.read_parquet(INGEST_PARQUET_PLACEHOLDER)
meta = {}
m = pl.scan_parquet("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/full_build/facts/research_facts_v3.parquet").filter(pl.col("geo_status")=="reportable").select(["reporting_city_id","reporting_city_name","reporting_province","reporting_region"]).unique(subset=["reporting_city_id"]).collect()
for r in m.to_dicts():
    meta[str(r["reporting_city_id"])] = r
out = []
for r in df.to_dicts():
    cid = str(r["city_id"])
    cm = meta.get(cid) or {}
    out.append({
        "message_id": r["message_id"], "city_id": cid,
        "cname": cm.get("reporting_city_name") or r.get("city_name") or "",
        "prov": cm.get("reporting_province") or r.get("province") or "",
        "region": cm.get("reporting_region") or "未知",
        "post_date": r["post_date"], "reply_date": r.get("reply_date"),
        "dept": r.get("dept_masked") or None, "cat": r.get("category_raw") or None,
        "l1": r["l1_id"], "l2": r["l2_id"],
        "tm": r["title_masked"], "cm": r["content_masked"], "platform": r.get("platform_id") or "online_p92",
    })
import base64
print("B64BEGIN" + base64.b64encode(json.dumps(out, ensure_ascii=False).encode()).decode() + "B64END")
'''.replace("INGEST_PARQUET_PLACEHOLDER", repr(INGEST_PARQUET))
    raw = run_local(["bash", AUTODL_SSH, "/root/autodl-tmp/rads/venv_web/bin/python -"], input_bytes=remote_exp.encode("utf-8"), timeout=180).decode()
    rows = json.loads(base64.b64decode(raw.split("B64BEGIN")[1].split("B64END")[0]))
    n_in = len(rows)
    assert n_in > 0
    print("loaded published rows in memory:", n_in, "release_id:", NEW_RELEASE_ID, flush=True)

    ri_prod_before = int(tc_psql_scalar("SELECT count(*) FROM rads_research.research_identity"))
    assert ri_prod_before == 4582548, f"unexpected prod RI count {ri_prod_before}"
    pr_ri = int(tc_psql_scalar("SELECT count(*) FROM p10_incr.research_identity"))
    pr_lab = int(tc_psql_scalar("SELECT count(*) FROM p10_incr.research_identity_labels_phase83"))
    pr_doc = int(tc_psql_scalar("SELECT count(*) FROM p10_incr.search_document"))
    pr_idx = int(tc_psql_scalar("SELECT count(*) FROM p10_incr.search_document_index_phase83"))

    ri_rows, id_rows, lab_rows, doc_rows = [], [], [], []
    mid_set = set()
    for r in rows:
        mid = r["message_id"]
        assert mid and mid not in mid_set, f"duplicate message_id within batch: {mid}"
        mid_set.add(mid)
        tm = re.sub(r"\s+", " ", r["tm"] or "").strip()
        cm = re.sub(r"\s+", " ", r["cm"] or "").strip()
        full = tm + cm
        tokens = " ".join(w for w in jieba.cut(full) if w.strip())
        text_len = len(full)
        pd_s = r["post_date"]
        y, m = int(pd_s[:4]), int(pd_s[5:7])
        q = f"{y}-Q{(m - 1) // 3 + 1}"
        rd = r.get("reply_date")
        rs = 3 if rd else 0
        iv = (datetime.date.fromisoformat(rd) - datetime.date.fromisoformat(pd_s)).days if rd else None
        ist = 0 if iv is None else (1 if iv < 0 else (2 if iv == 0 else (4 if iv > 3650 else 3)))
        rk = hashlib.sha256(("p10rk|" + mid).encode()).hexdigest()[:16]
        ri_rows.append([
            mid, rk, NEW_RELEASE_ID, r["city_id"], r["cname"], r["prov"], r["region"], q, y, m,
            pd_s, 3, rd, rs, ist, iv, r["dept"], r["platform"], r["cat"], r["cat"],
            None, None, None, None, None, None, "ok", None, "ok", "ok",
            True, "reportable", None, None, True,
        ])
        id_rows.append([mid])
        lab_rows.append([mid, r["l1"], r["l2"], "ok"])
        doc_rows.append([mid, r["city_id"], q, None, None, None, tm, cm, text_len, tokens])

    buf = io.StringIO()
    buf.write("\\set ON_ERROR_STOP on\nSET statement_timeout = 0;\nSET work_mem = '64MB';\nBEGIN;\n")
    buf.write("CREATE TEMP TABLE temp_p10_ids (message_id text PRIMARY KEY);\n")

    def copy_block(table_expr, csv_rows):
        buf.write(f"\\copy {table_expr} FROM STDIN WITH (FORMAT csv)\n")
        w = csv.writer(buf, lineterminator="\n", quoting=csv.QUOTE_MINIMAL)
        for r in csv_rows:
            w.writerow(r)
        buf.write("\\.\n")

    copy_block("temp_p10_ids (message_id)", id_rows)
    # Pre-insert duplicate guard inside transaction (rolls back everything if violated)
    buf.write(
        "DO $$ DECLARE dup_cnt bigint; BEGIN "
        "SELECT count(*) INTO dup_cnt FROM temp_p10_ids t JOIN p10_incr.research_identity r USING(message_id); "
        "IF dup_cnt <> 0 THEN RAISE EXCEPTION 'incoming message_id already exists in p10_incr: %', dup_cnt; END IF; "
        "END $$;\n"
    )
    copy_block(f"p10_incr.research_identity ({', '.join(RI_COLS)})", ri_rows)
    copy_block("p10_incr.research_identity_labels_phase83 (message_id, v3_topic_l1_id, v3_topic_l2_id, v3_status)", lab_rows)
    copy_block("p10_incr.search_document (message_id, reporting_city_id, quarter_effective, v3_topic_l1_id, v3_topic_l2_id, predicted_ctype, title_masked, content_masked, text_len, tokens)", doc_rows)

    buf.write("UPDATE p10_incr.search_document d SET tsv = to_tsvector('simple', d.tokens) FROM temp_p10_ids t WHERE d.message_id = t.message_id AND d.tsv IS NULL;\n")
    buf.write("INSERT INTO p10_incr.search_document_index_phase83 (message_id, reporting_city_id, quarter_effective, predicted_ctype, v3_topic_l1_id, v3_topic_l2_id, tsv) "
              "SELECT d.message_id, d.reporting_city_id, d.quarter_effective, d.predicted_ctype, l.v3_topic_l1_id, l.v3_topic_l2_id, d.tsv "
              "FROM temp_p10_ids t JOIN p10_incr.search_document d ON d.message_id=t.message_id "
              "JOIN p10_incr.research_identity_labels_phase83 l ON l.message_id=t.message_id;\n")
    buf.write("UPDATE p10_incr.search_coverage_phase83 SET "
              "search_documents = (SELECT count(*) FROM p10_incr.search_document), "
              "documents_with_tsv = (SELECT count(*) FROM p10_incr.search_document WHERE tsv IS NOT NULL), "
              "research_eligible_rows = (SELECT count(*) FROM p10_incr.research_identity r JOIN p10_incr.research_identity_labels_phase83 l ON l.message_id=r.message_id WHERE r.statistics_eligible AND r.privacy_review_status='ok' AND r.data_quality_status='ok'), "
              "statistical_eligible_rows = (SELECT count(*) FROM p10_incr.research_identity WHERE statistics_eligible), "
              "computed_at = now() WHERE id = 1;\n")
    buf.write("ANALYZE p10_incr.research_identity; ANALYZE p10_incr.research_identity_labels_phase83; ANALYZE p10_incr.search_document; ANALYZE p10_incr.search_document_index_phase83;\n")
    buf.write(
        "DO $$ DECLARE n_new bigint; BEGIN "
        "SELECT count(*) INTO n_new FROM temp_p10_ids; "
        f"IF (SELECT count(*) FROM p10_incr.research_identity) <> {pr_ri} + n_new THEN RAISE EXCEPTION 'ri count mismatch'; END IF; "
        f"IF (SELECT count(*) FROM p10_incr.research_identity_labels_phase83) <> {pr_lab} + n_new THEN RAISE EXCEPTION 'labels count mismatch'; END IF; "
        f"IF (SELECT count(*) FROM p10_incr.search_document) <> {pr_doc} + n_new THEN RAISE EXCEPTION 'doc count mismatch'; END IF; "
        f"IF (SELECT count(*) FROM p10_incr.search_document_index_phase83) <> {pr_idx} + n_new THEN RAISE EXCEPTION 'idx count mismatch'; END IF; "
        "IF (SELECT count(*) FROM p10_incr.search_document d JOIN temp_p10_ids t ON d.message_id=t.message_id WHERE d.tsv IS NULL) > 0 THEN RAISE EXCEPTION 'null tsv in new rows'; END IF; "
        "END $$;\nCOMMIT;\n"
    )
    sql_text = buf.getvalue()
    if os.environ.get("P10_INGEST_DRYROLLBACK") == "1":
        assert sql_text.endswith("COMMIT;\n")
        sql_text = sql_text[: -len("COMMIT;\n")] + "ROLLBACK;\n"

    out = run_local(["bash", TC_SSH, "python3 /home/ubuntu/rads/p10_deploy/pg_exec_stdin.py"], input_bytes=sql_text.encode("utf-8"), timeout=1300).decode("utf-8", "replace")
    print("PSQL EXEC OUTPUT TAIL:\n", out[-3000:], flush=True)
    if not out.startswith("RC=0"):
        raise RuntimeError("psql ingestion transaction failed — rolled back automatically")

    ri_prod_after = int(tc_psql_scalar("SELECT count(*) FROM rads_research.research_identity"))
    assert ri_prod_after == ri_prod_before, "production research_identity row count changed!"

    res = {
        "completed_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "elapsed_s": round(time.time() - t0, 1),
        "new_rows_inserted": n_in,
        "p10_schema_counts_before": {"research_identity": pr_ri, "labels": pr_lab, "doc": pr_doc, "index": pr_idx},
        "p10_schema_counts_after": {t: int(tc_psql_scalar(f"SELECT count(*) FROM p10_incr.{t}")) for t in ("research_identity", "research_identity_labels_phase83", "search_document", "search_document_index_phase83")},
        "prod_rads_research_research_identity_before_after": [ri_prod_before, ri_prod_after],
        "production_historical_tables_untouched": ri_prod_after == 4582548 and ri_prod_before == 4582548,
        "release_id_for_new_rows": NEW_RELEASE_ID,
    }
    if os.environ.get("P10_INGEST_DRYROLLBACK") == "1":
        res["dryrun_rolled_back_no_persist"] = True
    RESULT_JSON.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print("PG_INGEST_RESULT", json.dumps(res, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
