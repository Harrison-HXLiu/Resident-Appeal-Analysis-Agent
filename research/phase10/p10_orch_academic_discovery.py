#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Bounded academic open-dataset discovery (metadata only; no mass download; never enters 2026 official stats).

- GitHub and Hugging Face API requests run ONLY inside an isolated child process that sources AutoDL /etc/network_turbo
  (per user instruction); parent never inherits proxy vars and explicitly cleans proxy env after child exits.
- Zenodo API queried directly without academic acceleration proxy (proxy restricted to GitHub/HF domains only).
- Saves candidate metadata (title/name, url, license if stated, description snippet, platform) to persistent JSON.
  Does NOT download large datasets or alter official statistics (statistics_eligible_for_official_stats=False).
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
from pathlib import Path

WORK_OUT = Path("/root/autodl-tmp/p10_offline_work/p10_orchestrator/academic_discovery")
WORK_OUT.mkdir(parents=True, exist_ok=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-json", required=True)
    args = ap.parse_args()
    t0 = time.time()

    # Child script runs with network_turbo sourced only for GitHub/HF; uses direct only to api.github.com / huggingface.co
    child_py = r'''
import json, os, urllib.request, urllib.parse
out = {"hf": [], "github": []}
def fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": "rads-phase10-academic-metadata-check", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read().decode("utf-8"))

for q in ("12345 hotline", "government complaints china"):
    try:
        for d in fetch("https://huggingface.co/api/datasets?search=" + urllib.parse.quote(q) + "&limit=8"):
            out["hf"].append({"id": d.get("id"), "url": "https://huggingface.co/datasets/" + str(d.get("id")), "downloads": d.get("downloads"), "likes": d.get("likes"), "tags": [t for t in (d.get("tags") or []) if "license" in str(t).lower() or "202" in str(t)][:5], "last_modified": d.get("lastModified")})
    except Exception as e:
        out["hf"].append({"error": str(e)[:120]})
for q in ("12345 工单 数据", "12345 dataset"):
    try:
        r = fetch("https://api.github.com/search/repositories?q=" + urllib.parse.quote(q) + "&per_page=5")
        for it in r.get("items") or []:
            out["github"].append({"full_name": it.get("full_name"), "url": it.get("html_url"), "description": (it.get("description") or "")[:240], "license": (it.get("license") or {}).get("spdx_id") if isinstance(it.get("license"), dict) else None, "updated_at": it.get("updated_at"), "stars": it.get("stargazers_count")})
    except Exception as e:
        out["github"].append({"error": str(e)[:120]})
# Bounded file-tree metadata check for repos with 12345 in repo name (up to 2 repos, API only, 0 file downloads)
out["gh_tree_probe"] = []
seen_n = 0
for it in (out.get("github") or []):
    fn = it.get("full_name") or ""
    if not __import__("re").search(r"12345", fn) or seen_n >= 2:
        continue
    seen_n += 1
    try:
        meta = fetch("https://api.github.com/repos/" + fn)
        branch = meta.get("default_branch") or "main"
        tree = fetch(f"https://api.github.com/repos/{fn}/git/trees/{branch}?recursive=1")
        data_files = [{"path": e.get("path"), "size": e.get("size")} for e in (tree.get("items") or []) if str(e.get("path") or "").lower().endswith((".csv",".json",".jsonl",".xlsx",".xls",".parquet",".zip")) and e.get("type") == "blob"][:15]
        out["gh_tree_probe"].append({"repo": fn, "license": (meta.get("license") or {}).get("spdx_id") if isinstance(meta.get("license"), dict) else None, "data_files_count": len(data_files), "data_files_sample": data_files})
    except Exception as e:
        out["gh_tree_probe"].append({"repo": fn, "error": str(e)[:120]})
print("GH_HF_JSON " + json.dumps(out, ensure_ascii=False))
'''
    # Run inside bash subshell with source /etc/network_turbo; only exports apply inside subshell
    shell_cmd = "source /etc/network_turbo >/dev/null 2>&1 || true; exec /root/autodl-tmp/rads/venv/bin/python -s -"
    r1 = subprocess.run(["bash", "-c", shell_cmd], input=child_py.encode("utf-8"), capture_output=True, timeout=120, env={"PATH": "/usr/bin:/bin:/root/miniconda3/bin", "HOME": "/root"})

    # Confirm parent env still clean (never polluted by child or acceleration)
    proxy_keys = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")
    parent_proxy_present = {k: os.environ.get(k) for k in proxy_keys if os.environ.get(k)}

    gh_hf = {"hf": [], "github": []}
    txt = r1.stdout.decode("utf-8", "replace")
    if "GH_HF_JSON " in txt:
        gh_hf = json.loads(txt.split("GH_HF_JSON ", 1)[1].strip().splitlines()[0])

    # Zenodo direct WITHOUT academic proxy (clean env explicitly)
    clean_env = {k: v for k, v in os.environ.items() if k not in proxy_keys}
    zen_code = r'''
import json, urllib.request, urllib.parse
out = []
try:
    q = urllib.parse.quote('"12345" AND (hotline OR complaint OR government) AND china')
    req = urllib.request.Request("https://zenodo.org/api/records?q=" + q + "&size=8", headers={"User-Agent": "rads-academic-metadata-check"})
    with urllib.request.urlopen(req, timeout=20) as r:
        d = json.loads(r.read().decode())
    import re as _re
    for hit in (d.get("hits", {}) or {}).get("hits", []) or []:
        m = hit.get("metadata") or {}
        txt_blob = ((m.get("title") or "") + " " + (m.get("description") or "")).lower()
        rel_ok = ("12345" in txt_blob) or ("hotline" in txt_blob and bool(_re.search(r"china|chinese", txt_blob))) or ("市长信箱" in txt_blob) or ("政务热线" in txt_blob) or ("grievance" in txt_blob and bool(_re.search(r"china", txt_blob)))
        if not rel_ok:
            continue
        lic = m.get("license")
        out.append({"id": hit.get("id"), "doi": m.get("doi"), "title": m.get("title"), "publication_date": m.get("publication_date"), "license": (lic.get("id") if isinstance(lic, dict) else lic), "url": (hit.get("links") or {}).get("html"), "description": (m.get("description") or "")[:200]})
except Exception as e:
    out.append({"error": str(e)[:120]})
print(json.dumps(out, ensure_ascii=False))
'''
    r2 = subprocess.run(["/root/autodl-tmp/rads/venv/bin/python", "-s", "-c", zen_code], capture_output=True, text=True, timeout=40, env=clean_env)
    zenodo = json.loads(r2.stdout.strip().splitlines()[-1]) if r2.stdout.strip() else [{"error": r2.stderr[-100:]}]

    candidates = []
    for x in gh_hf.get("hf") or []:
        if "id" in x and (__import__("re").search(r"12345", str(x["id"])) or "hotline" in str(x["id"]).lower() or "complaint" in str(x["id"]).lower()):
            candidates.append({"platform": "HuggingFace", "name": x["id"], "url": x["url"], "license_or_tags": x.get("tags"), "note": "metadata candidate only; verify license & real message year & provenance before any download; never mix into official stats"})
    for x in gh_hf.get("github") or []:
        if "full_name" in x and (__import__("re").search(r"12345", x["full_name"]) or "hotline" in str(x.get("description")).lower() or "工单" in str(x.get("description") or "") or "投诉" in str(x.get("description") or "")):
            candidates.append({"platform": "GitHub", "name": x["full_name"], "url": x["url"], "license": x.get("license"), "description": x.get("description"), "stars": x.get("stars")})
    for x in zenodo or []:
        if "doi" in x:
            candidates.append({"platform": "Zenodo (direct no proxy)", **x})

    raw_bundle = {"hf_github": gh_hf, "zenodo": zenodo}
    ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    store_p = WORK_OUT / f"academic_metadata_discovery_{ts}.json"
    store_p.write_text(json.dumps({"generated_at_utc": ts, "raw": raw_bundle, "screened_candidates": candidates}, ensure_ascii=False, indent=2), encoding="utf-8")

    # Re-check parent proxy clean again after all subprocesses
    proxy_clean = all(not os.environ.get(k) for k in proxy_keys)
    out = {
        "task_kind": "ACADEMIC_OPEN_SOURCE_DISCOVERY",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "runtime_sec": round(time.time() - t0, 1),
        "gh_hf_subprocess_rc": r1.returncode, "gh_tree_probe": gh_hf.get("gh_tree_probe"), "gh_hf_stderr_tail": r1.stderr.decode("utf-8", "replace")[-200:],
        "discovered_candidates_count": len(candidates), "discovered_candidates": candidates[:40],
        "candidate_registry_path": str(store_p),
        "network_turbo_scope": "sourced ONLY inside isolated bash subshell for GitHub/HF API; Zenodo queried direct with proxy env stripped; never exported to 16 workers or orchestrator",
        "proxy_env_cleaned_after_subprocess": proxy_clean and not parent_proxy_present,
        "statistics_eligible_for_official_stats": False,
        "note": "Metadata discovery only; known 2023 Fujian / Sanya / climate / Wuhan datasets are NOT re-downloaded; candidates require license & real message year & provenance check before any small bounded fetch",
    }
    outp = Path(args.out_json)
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print("ACADEMIC_DISCOVERY_OK " + json.dumps({"count": len(candidates), "proxy_clean": out["proxy_env_cleaned_after_subprocess"], "gh_hf_rc": r1.returncode}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
