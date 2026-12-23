"""Phase 9.0 read-only API routes: server national report v9 and six-dimension city profile.

Runs inside the data-service container (stdlib + FastAPI + report_v9 modules only;
no pandas/matplotlib dependency). Never fabricates missing master or factpack data.
"""
from __future__ import annotations

import csv
import hashlib
import json
import os
import urllib.parse
from collections import Counter
from functools import lru_cache
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import Response

from .api import envelope

DIM_ORDER = ("city_size", "economic", "income", "industry", "population", "region")
DIM_LABELS = {
    "city_size": "城市规模",
    "economic": "经济发展水平",
    "income": "居民富裕程度",
    "industry": "产业结构",
    "population": "人口结构",
    "region": "区域位置",
}
DIM_GROUP_COL = {
    "city_size": "city_size_group_4",
    "economic": "economic_group",
    "income": "income_group",
    "industry": "industry_structure_group",
    "population": "population_structure_group",
    "region": "region_official",
}
DIM_YEAR_COL = {
    "city_size": None,
    "economic": "gdp_per_capita_year",
    "income": "urban_income_year",
    "industry": "industry_share_year",
    "population": "pop_struct_year",
    "region": None,
}
DIM_DEFAULT_ORDER = {
    "city_size": ["超大及特大城市", "大城市", "中等城市", "小城市"],
    "economic": ["高经济发展水平", "中经济发展水平", "低经济发展水平"],
    "income": ["高收入水平城市", "中收入水平城市", "低收入水平城市"],
    "industry": ["生产制造型", "服务业主导型", "综合型"],
    "population": ["人口集聚型", "人口基本平衡型", "人口外流型"],
    "region": ["东部", "中部", "西部", "东北"],
}

NUMERIC_CITY_FIELDS = (
    "city_size_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan",
    "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi",
    "first_industry_share", "second_industry_share", "third_industry_share",
    "permanent_pop_wan", "registered_pop_wan", "population_m_pct",
    "pop_struct_perm_wan", "pop_struct_reg_wan",
)
YEAR_CITY_FIELDS = (
    "gdp_per_capita_year", "urban_income_year", "industry_value_year", "industry_share_year",
    "permanent_pop_year", "registered_pop_year", "pop_struct_year",
)
STR_CITY_FIELDS = (
    "reporting_city_id", "city_name", "province", "region_official", "city_size_caliber",
    "city_size_group_4", "gdp_per_capita_basis", "economic_group", "income_group",
    "industry_share_basis", "industry_structure_group", "population_structure_group",
    "resource_city_type_2013",
)
GROUP_COLS_FOR_MISSING = (
    "city_size_group_4", "economic_group", "income_group",
    "industry_structure_group", "population_structure_group", "region_official",
)

MEDIA_TYPES = {
    "pdf": "application/pdf",
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "markdown": "text/markdown; charset=utf-8",
    "html": "text/html; charset=utf-8",
    "json": "application/json; charset=utf-8",
}
EXT_MAP = {"pdf": "pdf", "xlsx": "xlsx", "docx": "docx", "markdown": "md", "html": "html", "json": "json"}
MIME_FALLBACK_MAGIC = {"pdf": b"%PDF", "xlsx": b"PK", "docx": b"PK"}


def _clean_str(v: Any) -> str:
    if v is None:
        return ""
    s = str(v).strip()
    if s.lower() in ("nan", "none", "null", "unknown"):
        return ""
    return s


def _to_num(v: Any) -> float | int | None:
    s = _clean_str(v)
    if not s:
        return None
    try:
        f = float(s)
    except ValueError:
        return None
    if f != f or f in (float("inf"), float("-inf")):
        return None
    return int(f) if f.is_integer() and abs(f) < 1e15 and "." not in s else f


def _to_year(v: Any) -> int | str | None:
    s = _clean_str(v)
    if not s:
        return None
    if s.isdigit() and len(s) == 4:
        return int(s)
    n = _to_num(s)
    if isinstance(n, int) and 1900 <= n <= 2200:
        return n
    return s


def _master_path() -> Path:
    env = os.getenv("RADS_CITY_PROFILE")
    if env:
        return Path(env)
    return Path("/srv/rads/phase9/CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv")


def _rules_path() -> Path:
    env = os.getenv("RADS_PHASE9_CITY_RULES_JSON")
    if env:
        return Path(env)
    return _master_path().resolve().parent / "city_profile_rules.json"


def _factpack_path() -> Path:
    env = os.getenv("RADS_PHASE9_FACTPACK")
    if env:
        return Path(env)
    return Path("/srv/rads/phase9/national_report/NATIONAL_REPORT_FACTPACK_V1.json")


def _artifacts_dir() -> Path:
    env = os.getenv("RADS_PHASE9_ARTIFACTS_DIR")
    if env:
        return Path(env)
    return _factpack_path().resolve().parent / "artifacts"


@lru_cache(maxsize=4)
def _read_master_cached(path_s: str, mtime_ns: int) -> tuple[list[dict[str, str]], str]:
    p = Path(path_s)
    with p.open(encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    version = ""
    if rows and rows[0].get("master_version"):
        version = _clean_str(rows[0]["master_version"])
    if not version:
        version = p.stem
    return rows, version


@lru_cache(maxsize=4)
def _read_json_cached(path_s: str, mtime_ns: int) -> dict[str, Any]:
    return json.loads(Path(path_s).read_text(encoding="utf-8"))


def _load_master_or_503() -> tuple[list[dict[str, str]], str]:
    p = _master_path()
    if not p.is_file():
        raise HTTPException(status_code=503, detail="Phase 9 城市画像底表尚未部署到数据服务目录")
    try:
        rows, version = _read_master_cached(str(p), p.stat().st_mtime_ns)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail="Phase 9 城市画像底表读取失败，请联系运维核查") from exc
    if not rows:
        raise HTTPException(status_code=503, detail="Phase 9 城市画像底表为空，未提供空壳结果")
    return rows, version


def _load_rules_json() -> dict[str, Any]:
    p = _rules_path()
    if not p.is_file():
        return {}
    try:
        return _read_json_cached(str(p), p.stat().st_mtime_ns)
    except Exception:  # noqa: BLE001
        return {}


def _load_factpack_or_503() -> dict[str, Any]:
    p = _factpack_path()
    if not p.is_file():
        raise HTTPException(status_code=503, detail="全国报告数据事实包尚未生成或未部署到数据服务目录")
    try:
        fp = _read_json_cached(str(p), p.stat().st_mtime_ns)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail="全国报告事实包读取失败或格式损坏") from exc
    if not isinstance(fp, dict) or not isinstance(fp.get("by_period"), dict) or not fp["by_period"]:
        raise HTTPException(status_code=503, detail="全国报告事实包缺少有效统计周期内容")
    return fp


def _factpack_hash(fp: dict[str, Any]) -> str:
    calc = hashlib.sha256(
        json.dumps({k: v for k, v in fp.items() if k != "factpack_sha256"},
                   ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    stored = str(fp.get("factpack_sha256") or "")
    return stored or calc


def _quantiles(values: list[float]) -> tuple[float | None, float | None, float | None]:
    if not values:
        return None, None, None
    vals = sorted(values)

    def q(p: float) -> float:
        pos = (len(vals) - 1) * p
        lo = int(pos)
        hi = min(lo + 1, len(vals) - 1)
        return vals[lo] + (pos - lo) * (vals[hi] - vals[lo])

    return q(0.25), q(0.5), q(0.75)


def _compute_cutpoints_from_master(rows: list[dict[str, str]]) -> dict[str, Any]:
    def vals(col: str, only_nonres: bool = False) -> list[float]:
        out = []
        for r in rows:
            if only_nonres and _clean_str(r.get("resource_city_2013")) == "YES":
                continue
            n = _to_num(r.get(col))
            if n is not None:
                out.append(float(n))
        return out

    eco = vals("gdp_per_capita_yuan")
    inc = vals("urban_income_yuan")
    sec_nr = vals("second_industry_share", only_nonres=True)
    eco_q1, _, eco_q3 = _quantiles(eco)
    inc_q1, _, inc_q3 = _quantiles(inc)
    sec_q25, _, sec_q75 = _quantiles(sec_nr)
    return {
        "economic": {"cut1": eco_q1, "cut2": eco_q3, "n_values": len(eco), "unit": "元/人"},
        "income": {"cut1": inc_q1, "cut2": inc_q3, "n_values": len(inc), "unit": "元"},
        "industry": {
            "rules_mode": "p82_nonresource_q25_q75",
            "q25": sec_q25,
            "q75": sec_q75,
            "base_sample": "未列入2013资源型城市名单且具有第二产业占比的城市",
            "n_base": len(sec_nr),
            "unit": "%",
        },
        "population": {"lower_pct": -10.0, "upper_pct": 10.0, "unit": "%"},
        "city_size": {"boundaries_wan": [50.0, 100.0, 500.0]},
    }


def _definitions_bundle(rows: list[dict[str, str]]) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    from .report_v9.definitions import DIMENSION_SPECS, build_definitions

    rules = _load_rules_json()
    cutpoints = rules.get("cutpoints") if isinstance(rules.get("cutpoints"), dict) else None
    if not cutpoints:
        cutpoints = _compute_cutpoints_from_master(rows)
    defs = build_definitions(cutpoints)
    specs = [s for s in DIMENSION_SPECS if s["key"] in DIM_ORDER]
    return defs, specs


def _dim_year_distribution(rows: list[dict[str, str]], dkey: str) -> dict[str, int]:
    ycol = DIM_YEAR_COL[dkey]
    if not ycol:
        return {}
    gcol = DIM_GROUP_COL[dkey]
    cnt: Counter[str] = Counter()
    for r in rows:
        if not _clean_str(r.get(gcol)):
            continue
        y = _to_year(r.get(ycol))
        if y is not None:
            cnt[str(y)] += 1
    return dict(sorted(cnt.items()))


def _city_item(r: dict[str, str]) -> dict[str, Any]:
    item: dict[str, Any] = {}
    for k in STR_CITY_FIELDS:
        item[k] = _clean_str(r.get(k)) or None
    item["reporting_city_id"] = _clean_str(r.get("reporting_city_id")) or ""
    item["city_name"] = _clean_str(r.get("city_name")) or ""
    item["province"] = _clean_str(r.get("province")) or ""
    item["region_official"] = _clean_str(r.get("region_official")) or ""
    for k in NUMERIC_CITY_FIELDS:
        item[k] = _to_num(r.get(k))
    for k in YEAR_CITY_FIELDS:
        item[k] = _to_year(r.get(k))
    is_res = _clean_str(r.get("resource_city_2013")) == "YES"
    item["resource_city_2013"] = "YES" if is_res else "NOT_IN_2013_LIST"
    item["resource_city_label"] = "是" if is_res else "否（未列入2013名单）"
    if not item["resource_city_type_2013"]:
        item["resource_city_type_2013"] = None
    missing = []
    for dkey, col in zip(DIM_ORDER, GROUP_COLS_FOR_MISSING):
        if not _clean_str(r.get(col)):
            missing.append(dkey)
    item["missing_dimensions"] = missing
    return item


def _check_no_forbidden_text(report: dict[str, Any]) -> list[str]:
    forbidden = (
        "SFT dev", "AI trial", "research_candidate", "PENDING_MANUAL", "受控内部访问",
        "研究候选系统", "技术标识", "Phase 8", "v3_r17", "v3_r16", "SAME_SOURCE",
        "甲方尚未批准", "未达甲方", "模拟数据", "模拟研究样稿",
    )
    text_parts: list[str] = []
    for b in report.get("blocks") or []:
        t = b.get("type")
        if t in ("h1", "h2", "h3", "p", "note"):
            text_parts.append(str(b.get("text") or ""))
        elif t == "chart":
            ch = b.get("chart") or {}
            text_parts.append(str(ch.get("title") or ""))
            text_parts.append(str(ch.get("note") or ""))
            text_parts.extend(str(x) for x in ch.get("labels") or [])
            for s in ch.get("series") or []:
                text_parts.append(str(s.get("name") or ""))
        elif t == "table":
            text_parts.append(str(b.get("title") or ""))
            text_parts.append(str(b.get("note") or ""))
            for row in b.get("rows") or []:
                text_parts.extend(str(v) for v in row.values())
        elif t == "meta":
            for it in b.get("items") or []:
                text_parts.append(str(it.get("value") or ""))
    blob = "\n".join(text_parts)
    hits = [w for w in forbidden if w in blob]
    if report.get("paid_api_used"):
        hits.append("paid_api_used_nonfalse")
    if not (4000 <= int(report.get("han_char_count") or 0) <= 5000):
        hits.append("han_char_count_out_of_4000_5000")
    return hits


@lru_cache(maxsize=32)
def _render_report_cached(fp_path_s: str, fp_mtime_ns: int, fp_sha: str, period: str, taxonomy_path_s: str | None) -> dict[str, Any]:
    fp = _read_json_cached(fp_path_s, fp_mtime_ns)
    from .report_v9.renderer import render_report

    tp = Path(taxonomy_path_s) if taxonomy_path_s else None
    return render_report(fp, period, taxonomy_path=tp)


@lru_cache(maxsize=2)
def _quarter_pack(path: str, stamp: int, base_sha: str):
    q = _read_json_cached(path, stamp)
    if q.get("factpack_sha256") != _factpack_hash({k:v for k,v in q.items() if k != "factpack_sha256"}):
        raise ValueError("季度文件完整性校验失败")
    if q.get("parent_sha256") != base_sha:
        raise ValueError("季度包未匹配当前报告版本")
    return q


def _report_source(period):
    fp = _load_factpack_or_503()
    path = _factpack_path()
    available = list(fp.get("available_periods") or sorted(fp["by_period"]))
    p = period or ("2026-H1" if "2026-H1" in available else fp.get("default_period") or available[0])
    quarters = path.with_name("QUARTERS.json")
    if quarters.is_file():
        try:
            q = _quarter_pack(str(quarters), quarters.stat().st_mtime_ns, _factpack_hash(fp))
            available.extend(q["available_periods"])
            if p in q["available_periods"]:
                fp, path = q, quarters
        except (OSError, ValueError, KeyError) as exc:
            if p and "-Q" in p:
                raise HTTPException(503, "季度报告数据版本不匹配或读取失败") from exc
    if not p or p not in fp["by_period"]:
        raise HTTPException(404, "该报告期数据未达到全国报告覆盖要求或未发布")
    return fp, path, p, available


def _get_rendered_report(service: Any, period: str | None) -> dict[str, Any]:
    fp, fp_path, p, available = _report_source(period)
    fp_sha = _factpack_hash(fp)
    tax_env = os.getenv("RADS_TAXONOMY_YAML") or ""
    tax_s: str | None = tax_env if tax_env and Path(tax_env).is_file() else None
    try:
        report = dict(_render_report_cached(str(fp_path), fp_path.stat().st_mtime_ns, fp_sha, p, tax_s))
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=f"报告模板渲染参数无效：{str(exc)[:120]}") from exc
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail="全国报告确定性模板渲染失败，请检查事实包与模板版本") from exc

    report["available_periods"] = available
    q_p = urllib.parse.quote(str(p), safe="")
    base = f"/api/v1/reports/national-v9/export?period={q_p}"
    report["downloads"] = {
        "markdown": f"{base}&format=markdown",
        "html": f"{base}&format=html",
        "pdf": f"{base}&format=pdf",
        "xlsx": f"{base}&format=xlsx",
        "docx": f"{base}&format=docx",
        "factpack": f"{base}&format=json",
    }
    if "-Q" in p:
        for fmt in ("pdf","xlsx","docx"):
            report["downloads"].pop(fmt, None)
    report["paid_api_used"] = False
    if not report.get("release_id"):
        report["release_id"] = getattr(service.cfg, "release_id", None) or fp.get("release_id") or "unknown"
    hits = _check_no_forbidden_text(report)
    if hits:
        raise HTTPException(status_code=500, detail="全国报告质量自检未通过（禁用词或字数越界），已拦截发布")
    return report


def _artifact_from_manifest(fmt: str, period: str, factpack_sha: str) -> Path:
    adir = _artifacts_dir()
    candidates_manifests = [adir / period / "ARTIFACT_MANIFEST.json", adir / "ARTIFACT_MANIFEST.json"]
    manifest: dict[str, Any] | None = None
    manifest_base = adir
    for mp in candidates_manifests:
        if mp.is_file():
            try:
                manifest = json.loads(mp.read_text(encoding="utf-8"))
            except Exception as exc:  # noqa: BLE001
                raise HTTPException(status_code=503, detail="预生成报告文件清单损坏，已暂停二进制导出") from exc
            manifest_base = mp.parent
            break
    if manifest is None:
        raise HTTPException(status_code=404, detail=f"{fmt} 预生成导出文件清单尚未生成；可先使用 Markdown/HTML/JSON 服务端即时导出")

    mf_sha = str(manifest.get("factpack_sha256") or (manifest.get("report_factpack_sha256") or ""))
    per_map = manifest.get("periods") if isinstance(manifest.get("periods"), dict) else None
    sub: dict[str, Any] | None = None
    if per_map is not None:
        pentry = per_map.get(period)
        if not isinstance(pentry, dict):
            raise HTTPException(status_code=404, detail=f"报告期 {period} 尚无预生成 {fmt} 文件；可先使用 Markdown/HTML 导出")
        m_sub_sha = str(pentry.get("factpack_sha256") or mf_sha)
        files_section = pentry.get("files") or pentry.get("formats") or {}
        base_dir = Path(pentry.get("directory") or manifest_base)
        if not base_dir.is_absolute():
            base_dir = manifest_base / base_dir
        sub = {"factpack_sha256": m_sub_sha, "files": files_section}
        manifest_base = base_dir
    else:
        sub = manifest

    eff_sha = str(sub.get("factpack_sha256") or "")
    if eff_sha and eff_sha != factpack_sha:
        raise HTTPException(status_code=409, detail=f"{fmt} 预生成文件对应的数据版本与当前报告事实包不一致，需重新生成快照；可先使用 Markdown/HTML/JSON 导出")

    fsec = sub.get("files") or sub.get("formats") or sub.get("artifacts") or {}
    entry: Any = None
    if isinstance(fsec, dict):
        entry = fsec.get(fmt)
        if entry is None:
            ks = [k for k in fsec if str(k).endswith(f".{EXT_MAP[fmt]}")]
            if len(ks) == 1:
                entry = fsec[ks[0]]
    if entry is None and isinstance(sub.get(fmt), dict):
        entry = sub[fmt]

    target: Path | None = None
    expected_file_sha = ""
    if isinstance(entry, str):
        target = Path(entry)
        if not target.is_absolute():
            target = manifest_base / target
    elif isinstance(entry, dict):
        fn = entry.get("file_name") or entry.get("filename") or entry.get("path") or entry.get("file")
        expected_file_sha = str(entry.get("sha256") or "")
        if fn:
            target = Path(str(fn))
            if not target.is_absolute():
                target = manifest_base / target
        if entry.get("factpack_sha256") and str(entry["factpack_sha256"]) != factpack_sha:
            raise HTTPException(status_code=409, detail=f"{fmt} 文件数据版本与当前事实包不一致，请重新生成快照")

    if target is None or not target.is_file():
        fallback_dir = adir / period
        direct = fallback_dir / f"report.{EXT_MAP[fmt]}"
        matches = sorted(fallback_dir.glob(f"*.{EXT_MAP[fmt]}")) if fallback_dir.is_dir() else []
        if direct.is_file():
            target = direct
        elif len(matches) == 1:
            target = matches[0]
        else:
            raise HTTPException(status_code=404, detail=f"{fmt} 预生成导出文件尚未生成；可先使用 Markdown/HTML/JSON 即时导出")

    try:
        resolved_target = target.resolve()
        resolved_root = _artifacts_dir().resolve()
        if resolved_root not in resolved_target.parents and resolved_target != resolved_root:
            raise HTTPException(status_code=403, detail="导出文件路径不在受控目录内")
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=404, detail=f"{fmt} 预生成文件不存在") from exc

    raw = resolved_target.read_bytes()
    if len(raw) < 100:
        raise HTTPException(status_code=503, detail=f"{fmt} 预生成文件大小异常，已拒绝返回")
    magic = MIME_FALLBACK_MAGIC.get(fmt)
    if magic and not raw.startswith(magic):
        raise HTTPException(status_code=503, detail=f"{fmt} 预生成文件格式头校验失败，已拒绝返回")
    if expected_file_sha and hashlib.sha256(raw).hexdigest() != expected_file_sha:
        raise HTTPException(status_code=409, detail=f"{fmt} 文件哈希与清单不一致，已拒绝返回损坏快照")
    return resolved_target


def _attachment_headers(chinese_name: str, ascii_name: str) -> dict[str, str]:
    cn = chinese_name.replace("\r", "").replace("\n", "").replace('"', "")
    asc = ascii_name.replace("\r", "").replace("\n", "").replace('"', "")
    return {
        "Content-Disposition": f"attachment; filename=\"{asc}\"; filename*=UTF-8''{urllib.parse.quote(cn, safe='')}",
        "Cache-Control": "no-store",
    }


def register_phase9(app: FastAPI, service: Any, check_release) -> None:
    def svc_ensure():
        try:
            return service.ensure()
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=503, detail="数据服务尚未完成加载，请稍后重试") from exc

    @app.get("/reports/national-v9")
    @app.get("/api/v1/reports/national-v9")
    def national_report_v9(request: Request, period: str | None = None) -> dict:
        check_release(request)
        svc = svc_ensure()
        rep = _get_rendered_report(svc, period)
        return envelope(svc, rep, report_validation={"deterministic_template": True, "paid_api_used": False})

    @app.get("/reports/national-v9/export")
    @app.get("/api/v1/reports/national-v9/export")
    def national_report_v9_export(
        request: Request,
        period: str | None = None,
        format: str = Query("markdown", pattern="^(markdown|html|pdf|xlsx|docx|json)$"),
    ) -> Response:
        check_release(request)
        svc = svc_ensure()
        fp, _, period, _ = _report_source(period)
        if format == "json":
            rep = _get_rendered_report(svc, period)
            p = rep["period"]
            body = json.dumps(fp, ensure_ascii=False, indent=2).encode("utf-8")
            name_cn = f"全国居民政策诉求研究报告数据包_{p}.json"
            return Response(content=body, media_type=MEDIA_TYPES["json"], headers=_attachment_headers(name_cn, f"rads_factpack_{p}.json"))

        rep = _get_rendered_report(svc, period)
        p = rep["period"]
        if format == "markdown":
            from .report_v9.exporters import render_markdown

            body = render_markdown(rep).encode("utf-8")
            return Response(content=body, media_type=MEDIA_TYPES["markdown"],
                            headers=_attachment_headers(f"全国居民政策诉求研究报告_{p}.md", f"rads_national_report_{p}.md"))
        if format == "html":
            from .report_v9.exporters import render_html

            body = render_html(rep).encode("utf-8")
            return Response(content=body, media_type=MEDIA_TYPES["html"],
                            headers=_attachment_headers(f"全国居民政策诉求研究报告_{p}.html", f"rads_national_report_{p}.html"))

        fp_sha = _factpack_hash(fp)
        target = _artifact_from_manifest(format, p, fp_sha)
        body = target.read_bytes()
        return Response(content=body, media_type=MEDIA_TYPES[format],
                        headers=_attachment_headers(f"全国居民政策诉求研究报告_{p}.{EXT_MAP[format]}", f"rads_national_report_{p}.{EXT_MAP[format]}"))

    @app.get("/city-profile/overview")
    @app.get("/api/v1/city-profile/overview")
    def city_profile_overview(request: Request) -> dict:
        check_release(request)
        svc = svc_ensure()
        rows, master_ver = _load_master_or_503()
        rules_json = _load_rules_json()
        defs, specs = _definitions_bundle(rows)
        total = len(rows)
        dims_out = []
        for spec in specs:
            dkey = spec["key"]
            dmeta = defs.get(dkey, {})
            gcol = spec["column"]
            cnt: Counter[str] = Counter()
            for r in rows:
                g = _clean_str(r.get(gcol))
                if g:
                    cnt[g] += 1
            ordered: list[dict[str, Any]] = []
            seen: set[str] = set()
            for g in list(spec.get("group_order") or DIM_DEFAULT_ORDER[dkey]):
                if g in seen:
                    continue
                seen.add(g)
                if cnt.get(g, 0) > 0 or g in cnt:
                    ordered.append({"group": g, "cities": int(cnt.get(g, 0))})
            for g in sorted(k for k in cnt if k not in seen):
                ordered.append({"group": g, "cities": int(cnt[g])})
            coverage = sum(cnt.values())
            ydist = _dim_year_distribution(rows, dkey)
            year_note = str(dmeta.get("year_note") or dmeta.get("year_note_text") or "")
            if not year_note and ydist:
                top_yrs = sorted(ydist.items(), key=lambda kv: (-kv[1], kv[0]))[:6]
                yr_str = "、".join(f"{y}年{c}城" for y, c in top_yrs)
                year_note = f"已分组城市指标年份分布：{yr_str}。"
            if not year_note and dkey == "city_size":
                year_note = year_note or "规模口径以城市规模口径列标注（项目政策代理口径，非全市行政区域常住人口）。"
            else:
                year_note = year_note or "国家统计局东/中/西/东北四大区域划分，无年度缺失。"
            dims_out.append({
                "key": dkey,
                "label": spec["label"],
                "definition": str(dmeta.get("definition") or ""),
                "formula": str(dmeta.get("formula") or ""),
                "classification_text": str(dmeta.get("classification_text") or ""),
                "classification_text_detail": str(dmeta.get("classification_text_detail") or dmeta.get("classification_text") or ""),
                "coverage_cities": int(coverage),
                "missing_cities": int(total - coverage),
                "coverage_pct": round(coverage * 100.0 / total, 2) if total else 0.0,
                "year_note": year_note,
                "year_distribution": ydist,
                "groups": ordered,
            })
        master_cities_mapped = len({r["reporting_city_id"] for r in rows if r.get("reporting_city_id")})
        data = {
            "master_version": rules_json.get("master_version") or master_ver,
            "rules_version": rules_json.get("rules_version") or "city-grouping-v1",
            "total_cities": total,
            "distinct_city_ids": master_cities_mapped,
            "dimensions": dims_out,
            "source_note": rules_json.get("source_note") or (
                "来源以各城市统计公报、统计年鉴及住建部公开统计表为主；每城市每指标的来源机构、链接、年份、口径与计算方式见来源证据表。"
            ),
            "proxy_and_scope_notes": rules_json.get("proxy_and_scope_notes") or [
                "城市规模使用住建部2022年表2-2城区人口加城区暂住人口项目政策代理口径，严格区分全市行政区域常住人口，非七普严格城区常住值。",
                "人均GDP同时标注官方公布值（official_published）与同年官方值派生值（derived_same_year_official），同指标分母年份见来源证据表。",
                "人口结构代理 M 仅用同年配对常住人口与户籍人口计算，反映存量相对差异，不是年度人口净迁移率，当前仅部分城市具备同年配对条件。",
                "产业结构资源型城市按2013年国家名单独立识别，可与生产制造型/服务业主导型/综合型重叠，同时单列资源型与非资源型对照。",
            ],
            "rule_alternatives_summary": rules_json.get("rule_alternatives_summary") or {},
        }
        return envelope(svc, data)

    @app.get("/city-profile/cities")
    @app.get("/api/v1/city-profile/cities")
    def city_profile_cities(
        request: Request,
        dimension: str | None = None,
        group: str | None = None,
        region: str | None = None,
        province: str | None = None,
        q: str | None = None,
        limit: int = Query(500, ge=1, le=1000),
    ) -> dict:
        check_release(request)
        svc = svc_ensure()
        rows, _ = _load_master_or_503()
        if dimension is not None and dimension not in DIM_GROUP_COL:
            raise HTTPException(status_code=422, detail=f"未知维度 {dimension}，可选 {list(DIM_ORDER)}")
        if group and not dimension:
            raise HTTPException(status_code=422, detail="按分组筛选时必须同时指定 dimension 参数")
        filtered = rows
        if dimension:
            gcol = DIM_GROUP_COL[dimension]
            if group == "__MISSING__":
                filtered = [r for r in filtered if not _clean_str(r.get(gcol))]
            elif group is not None and group != "":
                filtered = [r for r in filtered if _clean_str(r.get(gcol)) == group]
        if region:
            filtered = [r for r in filtered if _clean_str(r.get("region_official")) == region]
        if province:
            pv = province.strip()
            filtered = [r for r in filtered if _clean_str(r.get("province")) in (pv, pv + "省", pv + "市") or _clean_str(r.get("province")).startswith(pv[:2])]
        if q and q.strip():
            needle = q.strip()
            filtered = [r for r in filtered if needle in _clean_str(r.get("city_name"))]
        filtered_sorted = sorted(filtered, key=lambda r: _clean_str(r.get("reporting_city_id")))
        items = [_city_item(r) for r in filtered_sorted[:limit]]
        return envelope(svc, {
            "total": len(filtered_sorted),
            "total_unfiltered": len(rows),
            "returned": len(items),
            "items": items,
            "filters": {"dimension": dimension, "group": group, "region": region, "province": province, "q": q, "limit": limit},
        })

    @app.get("/city-profile/structure")
    @app.get("/api/v1/city-profile/structure")
    def city_profile_structure(request: Request, period: str | None = None) -> dict:
        check_release(request)
        svc = svc_ensure()
        fp = _load_factpack_or_503()
        available = list(fp.get("available_periods") or sorted(fp["by_period"].keys()))
        p = period or fp.get("default_period") or available[0]
        if p not in fp["by_period"]:
            raise HTTPException(status_code=404, detail=f"报告期 {p} 无六维结构统计，可选报告期 {available}")
        bp = fp["by_period"][p]
        six = bp.get("six_dim_structure") or (fp.get("six_dim_structure") if p == fp.get("default_period") else None) or {}
        raw_dims = {d.get("key"): d for d in (six.get("dimensions") or [])}
        defs = {}
        try:
            mrows, _ = _load_master_or_503()
            defs, _ = _definitions_bundle(mrows)
        except HTTPException:
            defs = {}

        dims_out = []
        for dkey in DIM_ORDER:
            rd = raw_dims.get(dkey) or {}
            dd = defs.get(dkey) or {}
            l1_ids = list(rd.get("l1_ids") or [])
            l1_names = list(rd.get("l1_names") or [])
            groups_out = []
            for g in rd.get("groups") or []:
                topic_ok = int(g.get("topic_ok_rows") or 0)
                share_all = g.get("share_of_all_classified_pct")
                if share_all is None:
                    share_all = g.get("share_of_scope_classified_pct")
                groups_out.append({
                    "group": g.get("group"),
                    "cities": int(g.get("cities") or 0),
                    "topic_ok_rows": topic_ok,
                    "share_of_all_classified_pct": float(share_all or 0.0),
                    "share_of_scope_classified_pct": float(g.get("share_of_scope_classified_pct", share_all) or 0.0),
                    "l1_shares_pooled_pct": list(g.get("l1_shares_pooled_pct") or []),
                    "l1_shares_city_equal_pct": list(g.get("l1_shares_city_equal_pct") or []),
                    "top_l2": list(g.get("top_l2") or [])[:5],
                    "top_l2_by_major_l1": g.get("top_l2_by_major_l1"),
                    "top_l2_by_l1_note": g.get("top_l2_by_major_l1_note") or "",
                    "equal_weight_note": g.get("equal_weight_note") or "",
                    "focus_comparisons": g.get("focus_comparisons") or [],
                })
            sample_cities = int(rd.get("sample_cities") if rd.get("sample_cities") is not None else sum(g["cities"] for g in groups_out))
            missing_cities = int(rd.get("missing_cities") if rd.get("missing_cities") is not None else max(0, 289 - sample_cities))
            dims_out.append({
                "key": dkey,
                "label": rd.get("label") or DIM_LABELS[dkey],
                "definition": rd.get("definition") or dd.get("definition") or "",
                "formula": rd.get("formula") or dd.get("formula") or "",
                "classification_text": rd.get("classification_text") or dd.get("classification_text") or "",
                "classification_text_detail": rd.get("classification_text_detail") or dd.get("classification_text_detail") or "",
                "cutpoints": rd.get("cutpoints") or {},
                "tie_rule": rd.get("tie_rule") or "",
                "year_note": rd.get("year_note") or dd.get("year_note") or "",
                "sample_cities": sample_cities,
                "missing_cities": missing_cities,
                "missing_share_of_cities_pct": float(rd.get("missing_share_of_cities_pct") or (round(missing_cities / (sample_cities + missing_cities) * 100, 4) if (sample_cities + missing_cities) else 0.0)),
                "year_distribution": rd.get("year_distribution") or {},
                "message_coverage_share_pct": rd.get("message_coverage_share_pct"),
                "gdp_basis_city_counts": rd.get("gdp_basis_city_counts") or {},
                "descriptive_spread": rd.get("descriptive_spread"),
                "spread_by_l1": rd.get("spread_by_l1") or [],
                "l1_ids": l1_ids,
                "l1_names": l1_names,
                "groups": groups_out,
            })

        rc = six.get("resource_comparison") or {}
        res_group = rc.get("resource_group") or {"label": "资源型城市（2013名单）", "cities": 0, "top_l1": [], "focus_l2": []}
        nonres_group = rc.get("non_resource_group") or {"label": "未列入2013资源型城市名单", "cities": 0, "top_l1": [], "focus_l2": []}
        l1_top = six.get("l1_overall_top10") or []
        data = {
            "period": p,
            "period_label": bp.get("period_label") or p,
            "available_periods": available,
            "denominator_rule": six.get("denominator_rule") or "各组占比分母为该组有效分类留言数（topic_ok_rows）。",
            "weighting_note": six.get("weighting_note") or "城市等权口径为简单平均参考，不代表人口加权。",
            "master_cities_total": six.get("master_cities_total") or 289,
            "total_classified": six.get("total_classified"),
            "dimensions": dims_out,
            "resource_comparison": {
                "resource_group": res_group,
                "non_resource_group": nonres_group,
                "focus_l1": rc.get("focus_l1") or [],
                "l1_difference_table": rc.get("l1_difference_table") or [],
                "classification_note": rc.get("classification_note") or "",
                "denominator_note": rc.get("denominator_note") or "",
            },
            "l1_overall_top10": l1_top,
        }
        return envelope(svc, data)
