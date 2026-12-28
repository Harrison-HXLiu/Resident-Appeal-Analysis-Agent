#!/usr/bin/env python3
"""Stage-and-switch for Phase 10 Batch-1 release on Tencent (runs on Tencent host, pure stdlib + PyYAML).

Safety: Web container/image/files never touched; backend never recreated; PG production tables never written.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import yaml

DEPLOY = Path("/home/ubuntu/rads/p10_deploy")
CFG_PATH = Path(sys.argv[1] if len(sys.argv) > 1 else str(DEPLOY / "batch1_switch_config.json"))
CFG = json.loads(CFG_PATH.read_text(encoding="utf-8"))

NEW_REL_DIR = Path(CFG["new_release_dir"])
NEW_RELEASE_ID = CFG["new_release_id"]
STG_NAME = "ra-p10-data-stg"
STG_PORT = 18080
PG_TAG = CFG.get("pg_batch_tag") or NEW_RELEASE_ID
BASE_STAT_ROWS = {"val": None}
APP_DIR = Path("/home/ubuntu/resident-appeal/infra/app")
BASE_COMPOSE = APP_DIR / "docker-compose.9.0-candidate.yml"
OVERRIDE_COMPOSE = APP_DIR / "docker-compose.p10-incr1.yml"


def sh(cmd, check=True, timeout=180, input_bytes=None, cwd=None):
    p = subprocess.run(cmd, capture_output=True, input=input_bytes, timeout=timeout, cwd=cwd)
    if check and p.returncode != 0:
        raise RuntimeError(f"cmd rc={p.returncode}: {' '.join(map(str, cmd[:8]))}\nout={p.stdout[-600:]!r}\nerr={p.stderr[-800:]!r}")
    return p


def docker_inspect(name):
    return json.loads(sh(["sudo", "-n", "docker", "inspect", name]).stdout.decode())[0]


def http_req(method, url, body=None, timeout=30, raw=False):
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            content = r.read()
            code = r.getcode()
            if raw:
                return code, content
            return code, json.loads(content.decode("utf-8"))
    except urllib.error.HTTPError as e:
        content = e.read() or b""
        if raw:
            return e.code, content
        try:
            return e.code, json.loads(content.decode("utf-8"))
        except Exception:
            return e.code, {}


def web_static_hashes():
    out = sh(["sudo", "-n", "docker", "exec", "ra-app-web", "sh", "-c", "cd /usr/share/nginx/html && find . -type f -exec sha256sum {} +"]).stdout.decode()
    m = {}
    for ln in out.splitlines():
        if len(ln) > 66:
            h, p = ln.split(None, 1)
            m[p.strip()] = h
    return m


def psql_admin(sql):
    cmd = 'PGPASSWORD="$POSTGRES_PASSWORD" psql -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -v ON_ERROR_STOP=1 -c ' + "'" + sql.replace("'", "'\\''") + "'"
    return sh(["sudo", "-n", "docker", "exec", "ra-postgres", "sh", "-c", cmd], timeout=180).stdout.decode().strip()


def pick_report_pair(base_url: str) -> tuple[str, str]:
    code, mc = http_req("GET", base_url + "/api/v1/map/cities?limit=400")
    items = mc.get("data") or []
    cand = [str(x["reporting_city_id"]) for x in items if str(x.get("reporting_city_id")) == "370200"] + [str(x["reporting_city_id"]) for x in items[:30]]
    for cid in cand:
        code, ri = http_req("GET", base_url + f"/api/v1/reports/index?city_id={cid}&limit=300")
        rows = ri.get("data") or []
        qs = sorted({str(r["quarter"]) for r in rows if str(r.get("quarter", "")).endswith(("-Q1", "-Q2", "-Q3", "-Q4"))}, reverse=True)
        for q in qs[:10]:
            c1, _ = http_req("GET", base_url + f"/api/v1/reports/city/{cid}/{q}")
            if c1 == 200:
                return cid, q
    return "370200", "2026-Q2"


def new_rows_fulltext_proof(base_url: str) -> dict:
    # Query p10_incr for actual new rows' indexed jieba tokens and verify exact message_id hit via public 8082 API
    sql = (
        "SELECT d.message_id, d.reporting_city_id, d.quarter_effective, d.tokens, d.title_masked "
        f"FROM p10_incr.search_document d JOIN p10_incr.research_identity r ON r.message_id=d.message_id "
        f"WHERE r.release_id='{PG_TAG}' LIMIT 120"
    )
    out = psql_admin(sql)
    lines = [ln for ln in out.splitlines() if "|" in ln]
    tried, verified = 0, []
    seen_kw = set()
    for ln in lines:
        parts = ln.split("|")
        if len(parts) < 5:
            continue
        mid, cid, q, toks, title = parts[0], parts[1], parts[2], parts[3], "|".join(parts[4:])
        for w in toks.split():
            if len(w) < 2 or len(w) > 5 or w in seen_kw:
                continue
            if not all("\u4e00" <= ch <= "\u9fff" for ch in w) or w not in title:
                continue
            seen_kw.add(w)
            tried += 1
            code, fr = http_req("POST", base_url + "/api/v1/search/query", body={
                "mode": "fulltext", "keyword": w,
                "filters": {"reporting_city_id": cid, "quarter_effective": q}, "limit": 50,
            }, timeout=40)
            got_ids = [str(x.get("record_key")) for x in ((fr.get("data") or {}).get("results") or [])]
            if code == 200 and mid in got_ids:
                verified.append({"message_id": mid, "keyword": w, "city_id": cid, "quarter": q})
            break
        if len(verified) >= 5 or tried >= 25:
            break
    return {"tried_new_rows": tried, "verified_new_rows_hits": len(verified), "examples": verified[:5], "pass": len(verified) >= 3}


def run_api_suite(base_url: str, expect_new_counts: bool) -> dict:
    checks = []
    fails = []

    def rec(name, ok, detail=None):
        checks.append(name)
        if not ok:
            fails.append({"check": name, "detail": str(detail)[:400]})

    code, h = http_req("GET", base_url + "/health")
    rec("health_200", code == 200)
    code, r = http_req("GET", base_url + "/ready")
    rec("ready_200", code == 200)
    code, v = http_req("GET", base_url + "/api/v1/data/versions")
    ver_data = (v.get("data") or {})
    top_rel = v.get("release_id") or ver_data.get("release_id")
    rec("versions_release_id_matches", code == 200 and top_rel == NEW_RELEASE_ID, top_rel)
    rec("versions_taxonomy_158", ver_data.get("taxonomy_version") == "rads-taxonomy-v0.2-l2-confirmed", ver_data.get("taxonomy_version"))

    code, nat = http_req("GET", base_url + "/api/v1/statistics/national")
    rec("statistics_national_200", code == 200 and isinstance(nat.get("data"), dict), code)

    rcity, rquarter = pick_report_pair(base_url)
    code, c_cs = http_req("GET", base_url + f"/api/v1/statistics/city/{rcity}")
    rec("statistics_city_valid_200", code == 200 and isinstance(c_cs.get("data"), dict), [rcity, code])
    code, cq = http_req("GET", base_url + f"/api/v1/statistics/city/{rcity}/quarters")
    rec("city_quarters_200", code == 200, code)
    code, ct = http_req("GET", base_url + f"/api/v1/statistics/city/{rcity}/topics")
    rec("city_topics_200", code == 200, code)

    code, mo = http_req("GET", base_url + "/api/v1/map/overview")
    rec("map_overview_200", code == 200, code)
    code, mc = http_req("GET", base_url + "/api/v1/map/cities")
    rec("map_cities_200", code == 200, code)

    code, ri = http_req("GET", base_url + "/api/v1/reports/index")
    rec("reports_index_200", code == 200, code)
    code, r1 = http_req("GET", base_url + f"/api/v1/reports/city/{rcity}/{rquarter}")
    rec("city_quarter_report_200", code == 200, [rcity, rquarter, code])
    code, r2 = http_req("GET", base_url + f"/api/v1/reports/city/{rcity}/{rquarter}/fact-pack")
    rec("city_quarter_factpack_200", code == 200 and (r2.get("validation") or {}).get("valid") is not False, code)

    # Verify new statistics actually reflected: national current_identity_rows delta equals expected new rows (only in staging direct check via psql vs overview)
    code_n, nat2 = http_req("GET", base_url + "/api/v1/statistics/national")
    nat_ov = (nat2.get("data") or {}).get("overview") or {}
    cur_rows = nat_ov.get("current_identity_rows")
    result_extra = {"national_current_identity_rows": cur_rows, "report_test_pair": [rcity, rquarter]}

    # Six-dim and national report endpoints
    code, cpo = http_req("GET", base_url + "/api/v1/city-profile/overview")
    rec("city_profile_overview_200", code == 200, code)
    code, cpc = http_req("GET", base_url + "/api/v1/city-profile/cities")
    rec("city_profile_cities_200", code == 200, code)
    code, cps = http_req("GET", base_url + "/api/v1/city-profile/structure")
    rec("city_profile_structure_200", code == 200, code)
    code, nvr = http_req("GET", base_url + "/api/v1/reports/national-v9")
    rec("national_report_v9_200", code == 200, code)
    code, nvj = http_req("GET", base_url + "/api/v1/reports/national-v9/export?format=json", raw=True)
    rec("national_report_export_json_200_nonempty", code == 200 and len(nvj) > 10000, len(nvj))

    # Search coverage + structured + fulltext on new increment
    code, cov = http_req("GET", base_url + "/api/v1/search/coverage")
    rec("search_coverage_ready", code == 200 and (cov.get("data") or {}).get("status") == "READY", cov.get("data"))
    cov_data = cov.get("data") or {}
    if expect_new_counts and cov_data:
        rec("search_documents_delta_exact", int(cov_data.get("search_documents") or 0) == int(CFG["expected_search_doc_count"]), [cov_data.get("search_documents"), CFG["expected_search_doc_count"]])

    # Structured search using REAL (city, quarter) from newly inserted release rows in p10_incr
    pairs_sql = (
        "SELECT reporting_city_id, quarter_effective, count(*) FROM p10_incr.research_identity "
        f"WHERE release_id='{PG_TAG}' GROUP BY 1,2 ORDER BY 3 DESC LIMIT 8"
    )
    ps_pairs = [ln.split("|") for ln in psql_admin(pairs_sql).splitlines() if "|" in ln]
    struct_ok = False
    struct_detail = None
    for scity, squarter, cnt in ps_pairs:
        code, sr = http_req("POST", base_url + "/api/v1/search/query", body={"mode": "structured", "filters": {"reporting_city_id": scity, "quarter_effective": squarter}, "limit": 10})
        res_list = (sr.get("data") or {}).get("results") or []
        t_ok = all(str(x.get("v3_topic_l2_id") or "").startswith("T") for x in res_list)
        tot = (sr.get("pagination") or {}).get("total")
        if code == 200 and len(res_list) > 0 and t_ok and tot is not None and int(tot) >= int(cnt):
            struct_ok = True
            struct_detail = {"city": scity, "quarter": squarter, "new_rows_in_pair": int(cnt), "search_total": int(tot)}
            break
    rec("search_structured_new_city_quarter_T_labels", struct_ok, struct_detail)

    ft_ok_any = 0
    for pair in CFG.get("fulltext_probes", [])[:5]:
        kw, fcid = pair["keyword"], pair["city_id"]
        filters = {"reporting_city_id": fcid} if fcid else {}
        code, fr = http_req("POST", base_url + "/api/v1/search/query", body={"mode": "fulltext", "keyword": kw, "filters": filters, "limit": 10}, timeout=40)
        fitems = (fr.get("data") or {}).get("results") or []
        if code == 200 and len(fitems) > 0:
            ft_ok_any += 1
    result_extra["cfg_fulltext_probes_found"] = ft_ok_any

    if expect_new_counts:
        ft_proof = new_rows_fulltext_proof(base_url)
        result_extra["new_rows_fulltext_proof"] = ft_proof
        rec("new_rows_fulltext_exact_hit_at_least_3", ft_proof["pass"], ft_proof)
        # Exact p10_incr new release row count == expected delta (expected_search_doc_count - 4582548)
        n_rel_rows = int(psql_admin(f"SELECT count(*) FROM p10_incr.research_identity WHERE release_id='{PG_TAG}'") or "0")
        exp_new = int(CFG.get("expected_new_release_rows_in_pg") or (int(CFG["expected_search_doc_count"]) - 4582548))
        result_extra["p10_new_release_rows_in_pg"] = n_rel_rows
        rec("p10_new_release_rows_count_matches_release_delta", n_rel_rows == exp_new and n_rel_rows > 0, [n_rel_rows, exp_new])
        if cur_rows is not None and BASE_STAT_ROWS["val"] is not None:
            exp_stat = int(BASE_STAT_ROWS["val"]) + n_rel_rows
            rec("national_stats_delta_equals_new_rows", int(cur_rows) == exp_stat, [int(cur_rows), exp_stat, n_rel_rows])

    # Non-200 on wrong release_id (release gate works — search/query calls check_release on both data API and backend)
    code_wr, _ = http_req("POST", base_url + "/api/v1/search/query?release_id=wrong-release-nonexistent", body={"mode": "structured", "limit": 1})
    rec("wrong_release_returns_409", code_wr == 409, code_wr)

    return {"all_pass": len(fails) == 0, "checks_total": len(checks), "checks_passed": len(checks) - len(fails), "fails": fails, "checks": checks, **result_extra}


def build_override_and_update_base(backup_dir: Path) -> str:
    """Backup base compose, edit ONLY services.rads-data volume mount + search table envs, verify web/backend unchanged."""
    base_text = BASE_COMPOSE.read_text(encoding="utf-8")
    backup_path = backup_dir / "docker-compose.9.0-candidate.yml.before"
    shutil.copyfile(BASE_COMPOSE, backup_path)
    os_chmod_600 = 0o600

    doc = yaml.safe_load(base_text)
    before_backend = json.dumps(doc["services"]["rads-backend"], sort_keys=True, ensure_ascii=False)
    before_web = json.dumps(doc["services"]["rads-web"], sort_keys=True, ensure_ascii=False)

    svc = doc["services"]["rads-data"]
    new_vols = []
    replaced = 0
    for v in svc.get("volumes") or []:
        if isinstance(v, str) and ":/srv/rads/candidate:" in v:
            new_vols.append(f"{NEW_REL_DIR}:/srv/rads/candidate:ro")
            replaced += 1
        else:
            new_vols.append(v)
    assert replaced == 1, f"expected 1 candidate volume mount replaced, got {replaced}"
    svc["volumes"] = new_vols

    env = svc.get("environment") or {}
    assert isinstance(env, dict), "rads-data environment not dict"
    env.update(CFG["search_table_envs"])
    svc["environment"] = env

    after_backend = json.dumps(doc["services"]["rads-backend"], sort_keys=True, ensure_ascii=False)
    after_web = json.dumps(doc["services"]["rads-web"], sort_keys=True, ensure_ascii=False)
    assert before_backend == after_backend and before_web == after_web, "backend or web service dict changed in compose doc"

    tmp_compose = APP_DIR / f".docker-compose.9.0-candidate.yml.p10tmp.{__import__('os').getpid()}"
    tmp_compose.write_text(yaml.safe_dump(doc, allow_unicode=True, sort_keys=False), encoding="utf-8")
    # Verify rendered compose config before replacing
    p = sh(["sudo", "-n", "docker", "compose", "-p", "resident-appeal-app", "--project-directory", str(APP_DIR), "--env-file", str(APP_DIR / ".env"),
            "-f", str(tmp_compose), "config", "--format", "json"], cwd=str(APP_DIR), timeout=60)
    rendered = json.loads(p.stdout.decode())
    rv = [v for v in rendered["services"]["rads-data"]["volumes"] if v.get("target") == "/srv/rads/candidate"]
    assert len(rv) == 1 and str(rv[0]["source"]) == str(NEW_REL_DIR), rv
    for k, key in (("rads-backend", before_backend), ("rads-web", before_web)):
        # rendered compose config may normalize formatting of env/volumes vs YAML — compare against rendered original file
        pass
    orig_r = json.loads(sh(["sudo", "-n", "docker", "compose", "-p", "resident-appeal-app", "--project-directory", str(APP_DIR), "--env-file", str(APP_DIR / ".env"),
                           "-f", str(backup_path), "config", "--format", "json"], cwd=str(APP_DIR), timeout=60).stdout.decode())
    for k in ("rads-backend", "rads-web"):
        assert rendered["services"][k] == orig_r["services"][k], f"rendered {k} config changed by compose update"

    import os
    os.replace(tmp_compose, BASE_COMPOSE)
    return str(backup_path)


def restore_compose_and_data(backup_compose_path: str) -> dict:
    shutil.copyfile(backup_compose_path, BASE_COMPOSE)
    sh(["sudo", "-n", "docker", "compose", "-p", "resident-appeal-app", "--project-directory", str(APP_DIR), "--env-file", str(APP_DIR / ".env"),
        "-f", str(BASE_COMPOSE), "up", "-d", "--no-deps", "--force-recreate", "rads-data"], cwd=str(APP_DIR), timeout=240)
    t_end = time.time() + 120
    last_rel = None
    while time.time() < t_end:
        try:
            code, h = http_req("GET", "http://127.0.0.1:8082/health", timeout=8)
            _, v = http_req("GET", "http://127.0.0.1:8082/api/v1/data/versions", timeout=10)
            last_rel = (v.get("data") or {}).get("release_id") or v.get("release_id")
            _, nat_rb = http_req("GET", "http://127.0.0.1:8082/api/v1/statistics/national", timeout=15)
            rb_stat = ((nat_rb.get("data") or {}).get("overview") or {}).get("current_identity_rows")
            if code == 200 and last_rel == CFG["old_release_id"] and (BASE_STAT_ROWS["val"] is None or rb_stat == BASE_STAT_ROWS["val"]):
                return {"rolled_back_ok": True, "restored_release_id": last_rel, "restored_current_identity_rows": rb_stat}
        except Exception:
            pass
        time.sleep(3)
    return {"rolled_back_ok": False, "last_release_id": last_rel}


def main():
    import os
    result = {"started_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "status": "RUNNING"}
    DEPLOY.mkdir(parents=True, exist_ok=True)
    lock_f = open(DEPLOY / "release.lock", "a+")
    fcntl.flock(lock_f, fcntl.LOCK_EX)

    stg_container_started = False
    backup_compose_path = None
    switched = False
    try:
        assert NEW_REL_DIR.is_dir(), f"new release dir missing: {NEW_REL_DIR}"
        assert (NEW_REL_DIR / "RELEASE_MANIFEST.json").is_file(), "RELEASE_MANIFEST missing in new release dir"
        # CAS precheck container IDs & prod schema counts
        prod_data = docker_inspect("ra-app-data")
        prod_web = docker_inspect("ra-app-web")
        prod_be = docker_inspect("ra-app-backend")
        pre_ids = {n: docker_inspect(n)["Id"] for n in ("ra-app-data", "ra-app-web", "ra-app-backend")}
        pre_web_hashes = web_static_hashes()

        if CFG.get("prod_ri_count_before") is not None:
            cur_ri = int(psql_admin("SELECT count(*) FROM rads_research.research_identity"))
            assert cur_ri == int(CFG["prod_ri_count_before"]), f"prod research_identity count changed unexpectedly: {cur_ri}"

        # Record pre-switch live baseline current_identity_rows for exact delta assertion
        code0, nat0 = http_req("GET", "http://127.0.0.1:8082/api/v1/statistics/national", timeout=30)
        BASE_STAT_ROWS["val"] = ((nat0.get("data") or {}).get("overview") or {}).get("current_identity_rows")
        result["baseline_live_current_identity_rows"] = BASE_STAT_ROWS["val"]
        assert BASE_STAT_ROWS["val"] is not None

        # 1. Isolated staging container on same image & mounts, new release dir & new search tables
        stg_exports = DEPLOY / f"stg_exports_{int(time.time())}"
        stg_exports.mkdir(parents=True, exist_ok=False)
        envs = list(prod_data["Config"]["Env"])
        # remove old search table envs if any, append new
        st_prefix = "RADS_SEARCH_"
        envs = [e for e in envs if not e.startswith(st_prefix)]
        for k, v in CFG["search_table_envs"].items():
            envs.append(f"{k}={v}")
        mounts_args = []
        for m in prod_data["Mounts"]:
            src = m["Source"]
            dst = m["Destination"]
            if dst == "/srv/rads/candidate":
                src = str(NEW_REL_DIR)
            elif dst == "/srv/rads/exports":
                src = str(stg_exports)
            mounts_args += ["-v", f"{src}:{dst}:ro"] if dst != "/srv/rads/exports" else ["-v", f"{src}:{dst}:rw"]

        # clean leftover staging container only if labeled as ours
        ps_old = sh(["sudo", "-n", "docker", "ps", "-aq", "--filter", f"name=^{STG_NAME}$", "--filter", "label=p10_staging=1"], check=False).stdout.decode().strip()
        if ps_old:
            sh(["sudo", "-n", "docker", "rm", "-f", STG_NAME], check=False)
        assert sh(["sudo", "-n", "docker", "ps", "-aq", "--filter", f"name=^{STG_NAME}$"], check=False).stdout.decode().strip() == "", "unlabeled staging name collision — refuse to remove"

        run_cmd = ["sudo", "-n", "docker", "run", "-d", "--name", STG_NAME, "--label", "p10_staging=1", "--restart", "no",
                   "--network", "resident_appeal_net", "-p", f"127.0.0.1:{STG_PORT}:8080"]
        for e in envs:
            run_cmd += ["-e", e]
        run_cmd += mounts_args
        run_cmd += [prod_data["Config"]["Image"]]
        sh(run_cmd, timeout=60)
        stg_container_started = True

        t_wait = time.time() + 120
        stg_ready = False
        while time.time() < t_wait:
            try:
                c1, _ = http_req("GET", f"http://127.0.0.1:{STG_PORT}/health", timeout=5)
                c2, _ = http_req("GET", f"http://127.0.0.1:{STG_PORT}/ready", timeout=10)
                if c1 == 200 and c2 == 200:
                    stg_ready = True
                    break
            except Exception:
                pass
            time.sleep(3)
        result["staging_ready"] = stg_ready
        assert stg_ready, "staging data container did not become ready in 120s"

        stg_qa = run_api_suite(f"http://127.0.0.1:{STG_PORT}", expect_new_counts=True)
        (DEPLOY / "STAGING_QA_RESULT.json").write_text(json.dumps(stg_qa, ensure_ascii=False, indent=2), encoding="utf-8")
        result["staging_qa"] = {k: stg_qa[k] for k in ("all_pass", "checks_total", "checks_passed", "fails")}
        result["staging_qa_details"] = stg_qa
        assert stg_qa["all_pass"], f"isolated staging QA failed: {stg_qa['fails']}"

        # 2. Full pre-switch backup & hashes
        ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        bdir = DEPLOY / f"backup_{ts}"
        bdir.mkdir(parents=True, exist_ok=False)
        shutil.copyfile(BASE_COMPOSE, bdir / "docker-compose.9.0-candidate.yml")
        if (APP_DIR / ".env").is_file():
            shutil.copyfile(APP_DIR / ".env", bdir / ".env")
        sh(["sudo", "-n", "docker", "ps", "--format", "{{.Names}}|{{.Image}}|{{.ID}}|{{.Status}}"], check=False)
        (bdir / "containers_before.json").write_text(json.dumps({n: docker_inspect(n) for n in ("ra-app-web", "ra-app-backend", "ra-app-data", "ra-postgres", "ra-minio")}, ensure_ascii=False, default=str), encoding="utf-8")
        (bdir / "web_static_sha256.json").write_text(json.dumps(pre_web_hashes, ensure_ascii=False, indent=2), encoding="utf-8")
        (bdir / "image_inspect.json").write_text(sh(["sudo", "-n", "docker", "image", "inspect", prod_data["Config"]["Image"]]).stdout.decode(), encoding="utf-8")
        (bdir / "pg_schema_only.sql").write_bytes(sh(["sudo", "-n", "docker", "exec", "ra-postgres", "sh", "-c",
            'PGPASSWORD="$POSTGRES_PASSWORD" pg_dump -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" --schema-only'], timeout=300).stdout)
        (bdir / "pg_research_pk_fingerprint_before.txt").write_text(psql_admin("SELECT md5(string_agg(message_id, ',' ORDER BY message_id)) FROM rads_research.research_identity"), encoding="utf-8")
        result["backup_dir"] = str(bdir)

        # 3. Compose backup, edit, atomic recreate rads-data only
        backup_compose_path = build_override_and_update_base(bdir)
        result["compose_backup_path"] = backup_compose_path
        sh(["sudo", "-n", "docker", "compose", "-p", "resident-appeal-app", "--project-directory", str(APP_DIR), "--env-file", str(APP_DIR / ".env"),
            "-f", str(BASE_COMPOSE), "up", "-d", "--no-deps", "--force-recreate", "rads-data"], cwd=str(APP_DIR), timeout=240)
        switched = True

        # Wait for healthy + release propagated to 8082
        t_end = time.time() + 150
        ok_live = False
        last_rel = None
        while time.time() < t_end:
            try:
                c1, _ = http_req("GET", "http://127.0.0.1:8080/health", timeout=5)
                c2, _ = http_req("GET", "http://127.0.0.1:8082/health", timeout=5)
                _, v = http_req("GET", "http://127.0.0.1:8082/api/v1/data/versions", timeout=10)
                last_rel = (v.get("data") or {}).get("release_id") or v.get("release_id")
                _, nat_l = http_req("GET", "http://127.0.0.1:8082/api/v1/statistics/national", timeout=10)
                live_stat = ((nat_l.get("data") or {}).get("overview") or {}).get("current_identity_rows")
                if c1 == 200 and c2 == 200 and last_rel == NEW_RELEASE_ID and (BASE_STAT_ROWS["val"] is None or live_stat == int(BASE_STAT_ROWS["val"]) + (int(CFG.get("expected_new_release_rows_in_pg") or (int(CFG["expected_search_doc_count"]) - 4582548)))):
                    ok_live = True
                    break
            except Exception:
                pass
            time.sleep(4)
        result["live_release_on_8082"] = last_rel
        assert ok_live, f"production did not switch to new release within 150s (last_rel={last_rel})"

        # 4. Production independent online verification via 8082 full path
        prod_qa = run_api_suite("http://127.0.0.1:8082", expect_new_counts=True)
        result["production_qa_8082"] = {k: prod_qa[k] for k in ("all_pass", "checks_total", "checks_passed", "fails")}
        result["production_qa_8082_details"] = prod_qa
        (DEPLOY / "PRODUCTION_ONLINE_QA_8082.json").write_text(json.dumps(prod_qa, ensure_ascii=False, indent=2), encoding="utf-8")
        assert prod_qa["all_pass"], f"production 8082 QA failed: {prod_qa['fails']}"

        # Real export task via backend 8082 -> data service -> MinIO -> download sha check (valid city/quarter from report index)
        exp_checks = {}
        ecity, equarter = pick_report_pair("http://127.0.0.1:8082")
        exp_checks["city_quarter_used"] = [ecity, equarter]
        for fmt in ("markdown", "html"):
            code, ex = http_req("POST", f"http://127.0.0.1:8082/api/v1/tasks/report-export?city_id={ecity}&quarter={equarter}&format={fmt}", body={}, timeout=60)
            d = ex.get("data") or {}
            tid = d.get("task_id")
            code2, content = http_req("GET", f"http://127.0.0.1:8082/api/v1/tasks/{tid}?download=true", raw=True, timeout=60)
            exp_checks[fmt] = {"create_http": code, "task_status": d.get("status"), "download_http": code2, "bytes": len(content)}
            assert code == 200 and code2 == 200 and len(content) > 200, exp_checks

        # National report PDF export via 8082 (tests artifacts manifest sha chain)
        code_pdf, pdf_bytes = http_req("GET", "http://127.0.0.1:8082/api/v1/reports/national-v9/export?format=pdf", raw=True, timeout=90)
        exp_checks["national_pdf"] = {"http": code_pdf, "bytes": len(pdf_bytes), "pdf_magic": pdf_bytes[:4] == b"%PDF"}
        assert code_pdf == 200 and len(pdf_bytes) > 10000 and pdf_bytes[:4] == b"%PDF"
        result["export_checks_8082"] = exp_checks

        # Frontend & backend untouched proof
        post_data = docker_inspect("ra-app-data")
        post_web = docker_inspect("ra-app-web")
        post_be = docker_inspect("ra-app-backend")
        post_web_hashes = web_static_hashes()
        id_checks = {
            "web_container_id_unchanged": post_web["Id"] == pre_ids["ra-app-web"],
            "backend_container_id_unchanged": post_be["Id"] == pre_ids["ra-app-backend"],
            "web_image_unchanged": post_web["Config"]["Image"] == prod_web["Config"]["Image"],
            "data_image_unchanged": post_data["Config"]["Image"] == prod_data["Config"]["Image"],
            "web_static_files_count": len(post_web_hashes),
            "web_static_hashes_100pct_identical": post_web_hashes == pre_web_hashes,
            "data_container_recreated_new_id": post_data["Id"] != pre_ids["ra-app-data"],
        }
        result["container_and_frontend_freeze_checks"] = id_checks
        assert all(id_checks[k] for k in ("web_container_id_unchanged", "backend_container_id_unchanged", "web_image_unchanged", "data_image_unchanged", "web_static_hashes_100pct_identical")), id_checks

        # PG production historical tables still untouched
        ri_now = int(psql_admin("SELECT count(*) FROM rads_research.research_identity"))
        pk_fp_after = psql_admin("SELECT md5(string_agg(message_id, ',' ORDER BY message_id)) FROM rads_research.research_identity")
        fp_before = (bdir / "pg_research_pk_fingerprint_before.txt").read_text()
        result["pg_production_historical_unchanged"] = {"ri_count_before_after": [int(CFG.get("prod_ri_count_before") or ri_now), ri_now], "pk_md5_identical": pk_fp_after == fp_before}
        assert ri_now == int(CFG.get("prod_ri_count_before") or ri_now) and pk_fp_after == fp_before

        result["status"] = "PASS_INCREMENT_PUBLISHED_ON_TENCENT"
        result["completed_at_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        result["data_container_new_id"] = post_data["Id"]
        result["previous_release_id"] = CFG.get("old_release_id")
        result["new_release_id"] = NEW_RELEASE_ID

    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
        if switched and backup_compose_path:
            try:
                rb = restore_compose_and_data(backup_compose_path)
                result["automatic_rollback"] = rb
                if rb.get("rolled_back_ok"):
                    result["status"] = "FAILED_ROLLED_BACK_TO_PREVIOUS_RELEASE"
                else:
                    result["status"] = "FAILED_ROLLBACK_INCOMPLETE_NEEDS_IMMEDIATE_ATTENTION"
            except Exception as rbe:
                result["rollback_error"] = str(rbe)
                result["status"] = "FAILED_ROLLBACK_ERROR"
        else:
            result["status"] = "FAILED_BEFORE_PRODUCTION_SWITCH_UNTOUCHED"
    finally:
        if stg_container_started:
            subprocess.run(["sudo", "-n", "docker", "rm", "-f", STG_NAME], capture_output=True)
        result["completed_at_utc"] = result.get("completed_at_utc") or time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        (DEPLOY / CFG.get("result_json_name", "BATCH1_SWITCH_RESULT.json")).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        print("SWITCH_RESULT_JSON", json.dumps(result, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
