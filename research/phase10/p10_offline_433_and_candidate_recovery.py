#!/usr/bin/env python3
"""Offline cached-HTML adapter proof review for rejected/parser-mismatch candidates; register only offline-proven configs via native SX.register_candidate. 0 network calls."""
from __future__ import annotations

import glob
import hashlib
import json
import re
import sqlite3
import sys
import time
import urllib.parse
from collections import Counter
from pathlib import Path

import lxml.html as lh

sys.path.insert(0, "/ssd/rads_phase91/work_433_remediation")
sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p10_ds_consumption_prep as _DS  # noqa: E402
_DS._init_privacy_scanner()
if "/ssd/rads_phase92_code" not in sys.path:
    sys.path.append("/ssd/rads_phase92_code")

import p92_message_collector as M  # noqa: E402
import p95_source_expansion as SX  # noqa: E402
import p95_message_adapters as P95A  # noqa: E402
import p10_433_remediation_worker as W  # noqa: E402

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
RAW = Path("/ssd/rads_phase91/online_crawl/raw_html")
OUT_JSON = Path("/root/autodl-tmp/p10_offline_work/p10_offline_candidate_recovery_result.json")
TODAY = "2026-12-28"


def main():
    t0 = time.time()
    # 1. Build cached HTML index from .url.txt files (read-only)
    url_to_html = {}
    host_urls = {}
    for up in glob.glob(str(RAW / "*.html.url.txt")):
        try:
            u = Path(up).read_text(encoding="utf-8", errors="replace").strip().splitlines()[0].strip()
        except Exception:
            continue
        hp = up[: -len(".url.txt")]
        if Path(hp).is_file() and u.startswith("http"):
            url_to_html[u] = (hp, u)
            pu = urllib.parse.urlparse(u)
            host_urls.setdefault((pu.hostname or "").lower(), []).append((u, hp))

    con_ro = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    blocked_hosts = {str(r[0]).lower() for r in con_ro.execute("SELECT host FROM host_block")}
    robots_pol = {str(r[0]).lower(): str(r[1]) for r in con_ro.execute("SELECT scheme_host, policy FROM robots")}
    # Normalize robots map by hostname
    robots_host_pol = {}
    for sh, pol in robots_pol.items():
        h = urllib.parse.urlparse(sh if sh.startswith("http") else "https://" + sh).hostname or sh
        robots_host_pol[h.lower()] = pol

    c289 = W.load_city289_set()

    # 433 registry closed status breakdown
    reg433 = con_ro.execute("""
        SELECT r.excel_row_no, r.city, r.registered_source_key, COALESCE(m.status,'UNREGISTERED_NO_CFG'), m.config_json
        FROM p10_excel_source_registry r LEFT JOIN msg_source_cfg m ON m.source_key = r.registered_source_key
    """).fetchall()
    reg433_status = Counter(r[3] for r in reg433)
    reg433_rejected_keys = {r[2] for r in reg433 if r[3] == "CANDIDATE_REJECTED" and r[2]}

    targets = con_ro.execute("""
        SELECT source_key, family, city_name, province, city_id, config_json, status, last_note, blocked_reason
        FROM msg_source_cfg WHERE status IN ('CANDIDATE_REJECTED', 'STOPPED_PARSER_MISMATCH')
    """).fetchall()
    con_ro.close()
    print(f"targets total CANDIDATE_REJECTED+STOPPED_PARSER_MISMATCH: {len(targets)}", flush=True)

    outcome_counter = Counter()
    proven = []
    sample_unproven_reasons = []

    for sk, fam, cname, prov, cid, cfg_s, st, last_note, breason in targets:
        try:
            cfg = json.loads(cfg_s or "{}")
        except Exception:
            cfg = {}
        list_url = cfg.get("list_url") or cfg.get("url") or cfg.get("req_url") or ""
        note_all = f"{last_note or ''} {breason or ''}".lower()
        host = (urllib.parse.urlparse(list_url).hostname or "").lower()
        rec_base = {"source_key": sk, "original_status": st, "in_433_excel_registry": sk in reg433_rejected_keys, "host": host, "list_url_host_only": bool(host)}

        if not list_url or not host:
            outcome_counter["skipped_no_list_url"] += 1
            continue
        if host in blocked_hosts:
            outcome_counter["skipped_host_block"] += 1
            continue
        if st == "BLOCKED_REFUSED":
            outcome_counter["skipped_blocked_refused"] += 1
            continue
        if robots_host_pol.get(host) in ("disallow_host_blocked", "fail_closed_robots_html_waf"):
            outcome_counter["skipped_robots_or_waf_policy"] += 1
            continue
        ok_url, why_url = SX.policy_url_allowed(list_url)
        if not ok_url:
            outcome_counter["skipped_policy_url_precheck"] += 1
            continue
        if any(w in note_all for w in ("waf", "captcha", "验证码", "登录", "login", "robots")):
            outcome_counter["skipped_note_indicates_boundary"] += 1
            continue

        # Find cached HTML candidates offline only (exact URL or same path, then same-host list-like pages)
        pu_l = urllib.parse.urlparse(list_url)
        path_norm = pu_l.path.rstrip("/")
        cand_files = []
        for u0, hp0 in host_urls.get(host, []):
            pu0 = urllib.parse.urlparse(u0)
            if pu0.path.rstrip("/") == path_norm:
                cand_files.append((0, hp0, u0))
        if not cand_files:
            # fallback to up to 8 cached pages on same host
            cand_files = [(1, hp0, u0) for u0, hp0 in host_urls.get(host, [])[:12]]
        if not cand_files:
            outcome_counter["no_cached_html"] += 1
            continue

        best = None
        for _, hp, final_u in cand_files[:6]:
            raw_b = Path(hp).read_bytes()
            try:
                doc = lh.fromstring(raw_b)
            except Exception:
                continue
            # Candidate row xpaths
            row_xps = ["//li", "//tr"]
            ul_classes = {}
            for ul in doc.xpath("//ul[@class]"):
                _cparts = str(ul.get("class") or "").strip().split()
                cls = _cparts[0] if _cparts else ""
                if cls and len(cls) >= 3 and re.match(r"^[A-Za-z0-9_-]+$", cls):
                    ul_classes[cls] = ul_classes.get(cls, 0) + 1
            for cls, _ in sorted(ul_classes.items(), key=lambda x: -x[1])[:8]:
                row_xps.append(f"//ul[contains(concat(' ',normalize-space(@class),' '),' {cls} ')]//li")
            # Also div classes with many li children
            for xp in row_xps:
                try:
                    parsed = P95A.parse_html_mapped_list(raw_b, final_u, "text/html", {
                        "row_xpath": xp, "link_xpath_in_row": ".//a[@href]", "max_items_per_page": 80,
                    }, 1, M.clean_html_text, M.parse_date_iso, lh)
                except Exception:
                    continue
                items = parsed.get("items") or []
                dated = [it for it in items if it.get("post_date") and re.match(r"^20\d{2}-\d{2}-\d{2}$", str(it["post_date"]))]
                recent = [it for it in dated if "2025-06-01" <= str(it["post_date"]) <= TODAY]
                has_2026 = sum(1 for it in dated if str(it["post_date"]) >= "2026-01-01")
                score = (min(len(dated), 20), min(len(recent), 10), min(has_2026, 10))
                if best is None or score > best[0]:
                    best = (score, xp, final_u, dated, recent, has_2026, items)

        if not best:
            outcome_counter["offline_dom_parse_failed"] += 1
            continue
        score, best_xp, final_u, dated, recent, has_2026, all_items = best
        if len(dated) >= 5 and len(recent) >= 2 and len(all_items) >= 5:
            outcome_counter["offline_proven_recent_parseable"] += 1
            proven.append({
                **rec_base, "best_row_xpath": best_xp, "cached_url": final_u,
                "items_total": len(all_items), "items_with_date": len(dated), "recent_ge_2025_06": len(recent),
                "items_2026_on_page1": has_2026, "max_post_date": max(str(it["post_date"]) for it in dated),
                "orig_cfg": cfg, "orig_cname": cname, "orig_prov": prov, "orig_cid": cid,
            })
        else:
            outcome_counter["offline_parse_still_insufficient_or_stale"] += 1
            if len(sample_unproven_reasons) < 10:
                sample_unproven_reasons.append({"host": host, "dated_n": len(dated), "recent_n": len(recent), "items_n": len(all_items)})

    print(f"offline scan done in {time.time()-t0:.1f}s; proven={len(proven)}; registering via native SX.register_candidate...", flush=True)

    # Register proven configs via native SX.register_candidate in autocommit mode (exact project pattern)
    reg_results = Counter()
    reg_details = []
    if proven:
        con_rw = sqlite3.connect(DB, timeout=60, isolation_level=None)
        con_rw.execute("PRAGMA busy_timeout=60000")
        try:
            for p in proven:
                cfg_in = {k: v for k, v in p["orig_cfg"].items() if k not in ("source_key", "candidate_p95_source_key", "last_probe_status")}
                seed = f"{p['source_key']}|{p['cached_url']}|{p['best_row_xpath']}".encode("utf-8")
                new_sk = "p10offx_" + hashlib.sha256(seed).hexdigest()[:12]
                cfg_in.update({
                    "source_key": new_sk,
                    "family": "html_mapped",
                    "row_xpath": p["best_row_xpath"],
                    "link_xpath_in_row": ".//a[@href]",
                    "max_items_per_page": 60,
                    "origin_kind": "p10_offline_html_adapter_proof_20261228",
                    "city_name": p["orig_cname"],
                    "province": p["orig_prov"],
                    "city_id": str(p["orig_cid"]) if p["orig_cid"] is not None and str(p["orig_cid"]) in c289 else None,
                    "skip_details": False,
                    "offline_proof": {
                        "items_total": p["items_total"], "items_with_date": p["items_with_date"],
                        "recent_ge_2025_06": p["recent_ge_2025_06"], "items_2026_on_page1": p["items_2026_on_page1"],
                        "max_post_date": p["max_post_date"], "cached_url": p["cached_url"],
                        "replaces_failed_candidate_source_key": p["source_key"],
                    },
                })
                if not p["orig_cname"]:
                    cfg_in.pop("city_name", None)
                try:
                    sk_out, st_out = SX.register_candidate(con_rw, cfg_in, c289, time.time(), M.build_list_task_spec)
                    reg_results[str(st_out)] += 1
                    reg_details.append({"orig_sk": p["source_key"], "new_sk": sk_out, "native_status": st_out, "max_pd": p["max_post_date"], "dated_n": p["items_with_date"]})
                except Exception as e:
                    reg_results["EXCEPTION_" + type(e).__name__] += 1
        finally:
            con_rw.close()
    else:
        reg_results["NO_PROVEN_CANDIDATES_TO_REGISTER"] = 1

    total_outcomes = sum(outcome_counter.values())
    out = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "network_calls": 0,
        "runtime_sec": round(time.time() - t0, 1),
        "excel_433_registry_closed_status_breakdown": dict(sorted(reg433_status.items())),
        "excel_433_breakdown_sum": int(sum(reg433_status.values())),
        "rejected_and_parser_mismatch_targets_reviewed": len(targets),
        "offline_disposition_counts": dict(sorted(outcome_counter.items())),
        "offline_disposition_sum": total_outcomes,
        "native_register_candidate_results": dict(reg_results),
        "native_register_details": reg_details,
        "sample_unproven_metadata": sample_unproven_reasons,
        "policy_note": "Only non-host_block, non-WAF/robots-domain cached HTML sources were tested offline; registration only for configs proven offline to yield >=5 items with valid post_date and >=2 items dated >=2025-06-01. Native SX.register_candidate applies its own policy precheck and duplicate check.",
    }
    assert out["excel_433_breakdown_sum"] == 433, out["excel_433_breakdown_sum"]
    assert total_outcomes == len(targets), f"{total_outcomes} != {len(targets)}"
    OUT_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print("RESULT_JSON", json.dumps({k: out[k] for k in ("excel_433_registry_closed_status_breakdown", "rejected_and_parser_mismatch_targets_reviewed", "offline_disposition_counts", "native_register_candidate_results")}, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
