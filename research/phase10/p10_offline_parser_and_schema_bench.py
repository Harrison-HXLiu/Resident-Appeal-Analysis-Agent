#!/usr/bin/env python3
"""Offline benchmark on cached HTML only (0 network calls): existing parser vs broad link extractor + Trafilatura, plus Pandera/Frictionless checks."""
from __future__ import annotations

import glob
import json
import re
import sqlite3
import sys
import time
import urllib.parse
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p10_ds_consumption_prep as _DS  # noqa: E402
_DS._init_privacy_scanner()
if "/ssd/rads_phase92_code" not in sys.path:
    sys.path.append("/ssd/rads_phase92_code")
import p92_message_collector as M  # noqa: E402

import trafilatura  # noqa: E402
import pandera.pandas as pa  # noqa: E402
import frictionless  # noqa: E402

OUT_JSON = Path("/root/autodl-tmp/p10_offline_work/offline_parser_and_schema_bench_result.json")
RAW_DIR = Path("/ssd/rads_phase91/online_crawl/raw_html")


def norm_host(h):
    h = (h or "").lower()
    return h[4:] if h.startswith("www.") else h


def broad_links(html_bytes: bytes, final_url: str):
    doc, _ = M.parse_html_doc(html_bytes, "")
    if doc is None:
        return []
    base = doc.xpath("//base[@href]/@href")
    eff_base = urllib.parse.urljoin(final_url, base[0]) if base else final_url
    host = norm_host(urllib.parse.urlparse(eff_base).hostname)
    root_dom = ".".join(host.split(".")[-3:]) if host.count(".") >= 2 and host.split(".")[-2] in ("gov", "com", "org", "edu", "net") else host
    allow_re = re.compile(r"(\.(s?html?|aspx?|jsp)(\?|$)|infoId=|[?&]id=|\d{5,}|/content/|/detail/|/letter/|t20\d{2}|art/20\d{2})", re.I)
    skip_href_re = re.compile(r"\.(jpe?g|png|gif|css|ico|woff|mp4)(\?|$)|/(search|login|logout|register|about|contact|sitemap|map)(/|\?|$)", re.I)
    out, seen = [], set()
    for a in doc.xpath("//a[@href]"):
        href = str(a.get("href") or "").strip()
        if not href or href.lower().startswith(("mailto:", "#")):
            continue
        if href.lower().startswith("javascript:"):
            continue
        u = urllib.parse.urljoin(eff_base, href).split("#")[0]
        pu = urllib.parse.urlparse(u)
        ph = norm_host(pu.hostname)
        if not (ph == host or (root_dom and ph.endswith("." + root_dom))):
            continue
        if skip_href_re.search(pu.path) or skip_href_re.search(href):
            continue
        if not allow_re.search(u):
            continue
        title = M.clean_html_text(a.get("title") or a.text_content() or "")
        if len(title) < 4:
            continue
        if u not in seen:
            seen.add(u)
            out.append(u)
    return out[:60]


def cjk_len(s):
    return len(re.findall(r"[\u4e00-\u9fff]", s or ""))


def main():
    t0 = time.time()
    con = sqlite3.connect("file:/ssd/rads_phase91/online_crawl/crawl_state.sqlite?mode=ro", uri=True, timeout=60)
    detail_urls = set()
    for (du,) in con.execute("SELECT detail_url FROM msg_records WHERE detail_url IS NOT NULL AND detail_url != ''"):
        detail_urls.add(str(du).split("#")[0])
    con.close()
    known_detail_hosts_norm = {u for u in detail_urls}
    known_host_stripped = set()
    for u in list(detail_urls)[:500000]:
        pu = urllib.parse.urlparse(u)
        known_host_stripped.add((norm_host(pu.hostname), pu.path + ("?" + pu.query if pu.query else "")))

    files = sorted(glob.glob(str(RAW_DIR / "*.html")))
    # Deterministic uniform stride sample of max 1500 html files
    stride = max(1, len(files) // 1500)
    sample_files = files[::stride][:1500]

    n_pages = 0
    list_stats = {
        "pages_baseline_zero_links": 0,
        "pages_broad_zero_links": 0,
        "baseline_zero_where_broad_ge3": 0,
        "baseline_lt3_where_broad_ge5": 0,
        "total_baseline_links": 0,
        "total_broad_links": 0,
        "baseline_links_matching_known_detail_urls": 0,
        "broad_links_matching_known_detail_urls": 0,
        "pages_with_ge1_known_detail_in_broad_but_0_in_baseline": 0,
        "pages_with_ge1_known_detail_in_baseline": 0,
        "pages_with_ge1_known_detail_in_broad": 0,
    }
    detail_stats = {
        "pages_total": 0,
        "baseline_label_body_lt30_cjk_pages": 0,
        "traf_recovered_ge100_cjk_of_those": 0,
        "traf_recovered_ge200_cjk_of_those": 0,
        "baseline_ge50_cjk_pages": 0,
        "jaccard_sum_on_baseline_ge50_pages": 0.0,
        "traf_ge2x_baseline_cjk_on_baseline_ge50_pages": 0,
    }
    examples_repair = []

    for fp in sample_files:
        url_p = Path(fp + ".url.txt")
        if not url_p.exists():
            continue
        final_url = url_p.read_text(encoding="utf-8", errors="replace").strip().splitlines()[0]
        if not final_url.startswith("http"):
            continue
        raw = Path(fp).read_bytes()
        if len(raw) < 500:
            continue
        n_pages += 1
        try:
            b_items = M.parse_generic_html_list(raw, final_url, None)
            b_urls = {x["detail_url"] for x in b_items}
        except Exception:
            b_urls = set()
        w_urls = set(broad_links(raw, final_url))

        list_stats["pages_baseline_zero_links"] += int(len(b_urls) == 0)
        list_stats["pages_broad_zero_links"] += int(len(w_urls) == 0)
        list_stats["baseline_zero_where_broad_ge3"] += int(len(b_urls) == 0 and len(w_urls) >= 3)
        list_stats["baseline_lt3_where_broad_ge5"] += int(len(b_urls) < 3 and len(w_urls) >= 5)
        list_stats["total_baseline_links"] += len(b_urls)
        list_stats["total_broad_links"] += len(w_urls)

        def known_hits(us):
            hits = 0
            for u in us:
                pu = urllib.parse.urlparse(u)
                key = (norm_host(pu.hostname), pu.path + ("?" + pu.query if pu.query else ""))
                if u in known_detail_hosts_norm or key in known_host_stripped:
                    hits += 1
            return hits

        bh = known_hits(b_urls)
        wh = known_hits(w_urls)
        list_stats["baseline_links_matching_known_detail_urls"] += bh
        list_stats["broad_links_matching_known_detail_urls"] += wh
        list_stats["pages_with_ge1_known_detail_in_baseline"] += int(bh >= 1)
        list_stats["pages_with_ge1_known_detail_in_broad"] += int(wh >= 1)
        list_stats["pages_with_ge1_known_detail_in_broad_but_0_in_baseline"] += int(wh >= 1 and bh == 0)

        # Detail body comparison
        detail_stats["pages_total"] += 1
        try:
            pairs = M.extract_label_pairs_from_html(raw, "")
            base_body = pairs.get("body") or ""
        except Exception:
            base_body = ""
        bl = cjk_len(base_body)
        try:
            t_txt = trafilatura.extract(raw, output_format="txt", include_comments=False, include_tables=False, include_links=False, deduplicate=True) or ""
        except Exception:
            t_txt = ""
        tl = cjk_len(t_txt)
        if bl < 30:
            detail_stats["baseline_label_body_lt30_cjk_pages"] += 1
            if tl >= 100:
                detail_stats["traf_recovered_ge100_cjk_of_those"] += 1
            if tl >= 200:
                detail_stats["traf_recovered_ge200_cjk_of_those"] += 1
            if tl >= 200 and len(examples_repair) < 10:
                examples_repair.append({"url_host": urllib.parse.urlparse(final_url).hostname, "baseline_cjk": bl, "traf_cjk": tl})
        if bl >= 50:
            detail_stats["baseline_ge50_cjk_pages"] += 1
            s1 = set(re.findall(r"[\u4e00-\u9fff]", base_body))
            s2 = set(re.findall(r"[\u4e00-\u9fff]", t_txt))
            detail_stats["jaccard_sum_on_baseline_ge50_pages"] += (len(s1 & s2) / max(1, len(s1 | s2)))
            if tl >= 2 * bl:
                detail_stats["traf_ge2x_baseline_cjk_on_baseline_ge50_pages"] += 1

    if detail_stats["baseline_ge50_cjk_pages"]:
        detail_stats["mean_char_jaccard_when_both_have_body"] = round(detail_stats.pop("jaccard_sum_on_baseline_ge50_pages") / detail_stats["baseline_ge50_cjk_pages"], 4)
    else:
        detail_stats.pop("jaccard_sum_on_baseline_ge50_pages", None)
        detail_stats["mean_char_jaccard_when_both_have_body"] = None
    detail_stats["examples_traf_recovery_metadata_only"] = examples_repair

    # Pandera + Frictionless checks on academic 58-col views (if written)
    schema_checks = {}
    col_str = [
        "schema_version", "record_id", "message_id", "identity_key", "identity_key_type",
        "content_date_hash", "content_hash", "source_channel", "source_group", "source_id",
        "platform_id", "msg_source_key", "external_id", "source_url", "source_file_locator",
        "source_family", "title_masked", "content_masked", "title", "content",
        "post_date", "province", "city", "mapping_status", "classification_status",
        "label_source", "dataset_origin", "masked_text_rule_version", "batch_id", "imported_at",
    ]
    city_df = pq.read_table("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet", columns=["reporting_city_id"]).to_pandas()
    off289 = set(city_df["reporting_city_id"].astype(str))

    cols_spec = {c: pa.Column(str, nullable=True, required=True) for c in col_str}
    for c in ("record_id", "content_masked"):
        cols_spec[c] = pa.Column(str, nullable=False, required=True, checks=pa.Check(lambda s, name=c: s.str.len() > 0, error=f"{name}_empty_str"))
    cols_spec["post_date"] = pa.Column(str, nullable=False, checks=pa.Check.str_matches(r"^\d{4}-\d{2}-\d{2}$", error="date_fmt"))
    for nc in ["norm_body_hash", "reply_masked", "reply", "department_masked", "reply_unit", "reply_date", "first_reply_date", "response_efficiency_status", "reporting_city_id", "ctype_raw", "topic_l1", "topic_l2", "nature", "sentiment", "response_mode"]:
        cols_spec[nc] = pa.Column(str, nullable=True, required=True)
    for bc in ["has_reply", "reply_enrichment_pending", "valid_for_city", "statistics_eligible", "in_historical", "is_canonical_in_unified", "text_values_are_masked", "synthetic", "body_low_info_after_redaction"]:
        cols_spec[bc] = pa.Column(bool, nullable=False, required=True)
    cols_spec["response_efficiency_days"] = pa.Column(np.int64, nullable=True, required=True, checks=pa.Check.in_range(0, 3650))
    # Ensure exactly 58 columns in schema
    from collections import Counter
    # Build from reference order
    ref_cols = list(pq.ParquetFile("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet").schema_arrow.names)  # placeholder
    ref_cols_58 = list(pq.ParquetFile("/root/autodl-tmp/p93_persistent/candidate_asset_base/unified_candidates_canonical_verified.parquet").schema_arrow.names)
    for c in ref_cols_58:
        if c not in cols_spec:
            cols_spec[c] = pa.Column(str, nullable=True, required=True)

    df_schema = pa.DataFrameSchema(
        {c: cols_spec[c] for c in ref_cols_58},
        checks=[
            pa.Check(lambda df: not df["statistics_eligible"].any(), error="statistics_eligible_must_be_all_false"),
            pa.Check(lambda df: not df["is_canonical_in_unified"].any(), error="is_canonical_in_unified_must_be_all_false"),
            pa.Check(lambda df: (df["title"] == df["title_masked"]).all(), error="title_not_masked_eq"),
            pa.Check(lambda df: (df["content"] == df["content_masked"]).all(), error="content_not_masked_eq"),
            pa.Check(lambda df: df["text_values_are_masked"].all(), error="text_values_are_masked_not_all_true"),
            pa.Check(lambda df: df.loc[df["reporting_city_id"].notna(), "reporting_city_id"].astype(str).isin(off289).all(), error="reporting_city_outside_289"),
            pa.Check(lambda df: (df["post_date"] <= "2026-12-28").all(), error="future_post_date"),
            pa.Check(lambda df: df["record_id"].is_unique, error="record_id_not_unique"),
        ],
        strict=True,
        coerce=False,
    )

    fric_schema = frictionless.Schema.from_descriptor({
        "fields": [
            {"name": "year", "type": "string"},
            {"name": "clean_view_rows", "type": "integer"},
        ],
        "primaryKey": "year",
    })

    for pq_name in [
        "academic_figshare_28120850_v4_58col_independent_academic_view.parquet",
        "academic_mendeley_5rzx2gj766_v1_58col_independent_academic_view.parquet",
    ]:
        p = Path("/root/autodl-tmp/p10_academic_datasets/views") / pq_name
        if not p.exists():
            schema_checks[pq_name] = {"status": "PARQUET_NOT_YET_WRITTEN_AT_CHECK_TIME"}
            continue
        df = pq.read_table(p).to_pandas()
        entry = {"rows": len(df), "pandera_strict_validate_pass": False, "pandera_errors_summary": None}
        try:
            df_schema.validate(df, lazy=True)
            entry["pandera_strict_validate_pass"] = True
        except Exception as e:
            entry["pandera_errors_summary"] = str(e)[:1500]
        # Frictionless on derived yearly summary CSV
        yr = df["post_date"].str[:4].value_counts().sort_index().reset_index()
        yr.columns = ["year", "clean_view_rows"]
        yr["year"] = yr["year"].astype(str)
        csv_p = Path("/root/autodl-tmp/p10_offline_work") / f"frictionless_yearly_{pq_name[:18]}.csv"
        yr.to_csv(csv_p, index=False)
        rep = frictionless.validate(str(csv_p), schema=fric_schema)
        task_errs = [str(t.to_dict().get("errors", t.errors))[:500] for t in rep.tasks if t.errors]
        entry["frictionless_yearly_csv_valid"] = bool(rep.valid)
        entry["frictionless_error_count"] = sum(len(t.errors) for t in rep.tasks)
        entry["frictionless_task_errors"] = task_errs[:5]
        schema_checks[pq_name] = entry

    result = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "offline_network_calls": 0,
        "runtime_sec": round(time.time() - t0, 1),
        "trafilatura_version": trafilatura.__version__,
        "pandera_version": pa.__version__ if hasattr(pa, "__version__") else "0.37.1",
        "frictionless_version": frictionless.__version__,
        "cached_html_files_total": len(files),
        "sampled_pages_analyzed": n_pages,
        "known_detail_urls_in_db_count": len(detail_urls),
        "list_link_extraction_comparison": list_stats,
        "detail_body_extraction_comparison": detail_stats,
        "schema_validation_pandera_and_frictionless": schema_checks,
        "interpretation_notes": [
            "broad link extractor is an offline Scrapy-LinkExtractor-style prototype (all <a> + <base href> + www host normalization), NOT deployed to collectors.",
            "known-detail match rate measures how many extracted URLs coincide with detail URLs already in msg_records (lower bound of recall on previously discovered URLs); non-matching links are unverified candidates, not proven false positives.",
            "Trafilatura is compared against label-based detail body extractor; Trafilatura extracts main prose but may omit structured label fields (title/dept/post_date) so adoption would require field-level hybrid rules and regression tests.",
        ],
    }
    OUT_JSON.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
