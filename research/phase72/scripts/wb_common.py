"""RADS Phase 7.2 / 工作线B — 289 城官方属性数据库「缺失省份补采」公共适配层。

本模块只做**公开官方页面**的读取与文本归一化，不做任何访问控制绕过：
  * 只使用站点自身公开提供的 HTML 正文、公开附件（PDF/DOCX/XLS/XLSX）；
  * 遇到 401/403/412/验证码一律放弃该来源并如实记录失败原因；
  * 不解析、不逆向任何反爬签名/加密参数。

提供：
  fetch(url)                        -> (status, bytes, content_type)
  find_attachments(html, base_url)  -> [url]            页面正文附件（pdf/doc/docx/xls/xlsx）
  js_string_payload(html, varname)  -> str | None      取出页面内嵌的 JS 字符串正文（服务端已渲染数据）
  clean_text(text)                  -> str             去 PDF 页码标记等版面噪声
  load_master()                     -> 289 城主表行
  write_rows(path, rows, fieldnames)

硬规则（与 V3 一致）：
  * 只记录能在来源文本中直接定位到的数值；匹配不到就留空，绝不估算/插值。
  * 每个值记录 来源URL / 统计年份 / 发布机构 / 原始单位 / 行政范围 / 提取方法 / 证据位置 / 证据片段。
"""
from __future__ import annotations

import csv
import json
import re
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PROFILE_DIR = ROOT / "05_city_profiles"
OUT_DIR = ROOT / "05_city_profiles"
WORK_DIR = ROOT / ".tmp" / "worklineB"
MASTER = PROFILE_DIR / "CITY_PROFILE_289_WITH_METRICS_V3.csv"

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"}

sys.path.insert(0, str(Path(__file__).resolve().parent))
import l6_extract_lib as L  # noqa: E402  复用 V3 的 fetch / to_text / strip_html

METRIC_LABELS = {
    "gdp_yi": "地区生产总值（亿元）",
    "gdp_per_capita_yuan": "人均地区生产总值（元）",
    "permanent_pop_wan": "年末常住人口（万人）",
    "urban_income_yuan": "城镇居民人均可支配收入（元）",
    "rural_income_yuan": "农村居民人均可支配收入（元）",
    "all_income_yuan": "全体居民人均可支配收入（元）",
    "first_industry_share": "第一产业占GDP比重（%）",
    "second_industry_share": "第二产业占GDP比重（%）",
    "third_industry_share": "第三产业占GDP比重（%）",
    "registered_pop_wan": "年末户籍人口（万人）",
    "urbanization_rate": "常住人口城镇化率（%）",
}

CORE_METRICS = list(METRIC_LABELS)[:9]

FIELDS = ["province", "city_name", "metric", "value", "raw_number", "unit_original",
          "unit_normalized", "reference_year", "source_title", "source_url",
          "source_organization", "admin_scope", "extraction_method", "evidence_location",
          "evidence_snippet", "footnote_suspect", "match_rule", "retrieved_at"]

LOG_FIELDS = ["province", "city_name", "year", "url", "http_status", "bytes", "content_type",
              "extraction_method", "text_len", "metrics_found", "source_kind", "note"]


# ------------------------------------------------------------------ fetch ----

def fetch(url: str, timeout: int = 40, retries: int = 1) -> tuple[int, bytes, str]:
    """公开页面读取；失败返回 (code, b'', '')。code=-1 表示网络层异常。"""
    last = (-1, b"", "")
    for i in range(retries + 1):
        try:
            r = urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout)
            raw = r.read(12_000_000)
            return r.status, raw, r.headers.get("Content-Type", "")
        except Exception as e:  # noqa: BLE001
            code = getattr(e, "code", -1)
            last = (code if isinstance(code, int) else -1, b"", "")
            if i < retries:
                time.sleep(1.5)
    return last


def fetch_text(url: str, timeout: int = 40) -> tuple[int, str]:
    st, raw, _ = fetch(url, timeout=timeout)
    return st, L.decode(raw) if raw else ""


# ------------------------------------------------------------ attachments ----

ATT_RE = re.compile(r"\.(pdf|docx?|xlsx?)\s*$", re.I)
# 大汉版通 / JPAAS 模板的附件下载器：路径是 downfile.jsp，真实文件名在 query 里
ATT_QUERY = re.compile(r"(?:filename|showname)=([^&]+)", re.I)


def find_attachments(html: str, base_url: str) -> list[str]:
    """返回页面中指向公开附件（PDF/DOC/DOCX/XLS/XLSX）的绝对 URL，去重保序。"""
    out: list[str] = []
    for m in re.finditer(r'(?is)<a[^>]+href="([^"]+)"', html):
        href = m.group(1).strip()
        if href.lower().startswith(("javascript:", "#", "mailto:")):
            continue
        full = urllib.parse.urljoin(base_url, href)
        path = full.split("?")[0]
        ok = bool(ATT_RE.search(path))
        if not ok and "downfile.jsp" in path.lower():
            q = ATT_QUERY.search(href)
            ok = bool(q and ATT_RE.search(q.group(1)))
        if ok and full not in out:
            out.append(full)
    return out


def js_string_payload(html: str, varname: str) -> str | None:
    """取出页面内嵌的 `var <varname> = "…";` JS 字符串（内容为服务端已渲染的正文 HTML）。"""
    m = re.search(rf'(?is)\bvar\s+{re.escape(varname)}\s*=\s*"((?:[^"\\]|\\.)*)"', html)
    if not m:
        return None
    body = m.group(1)
    try:
        return json.loads('"' + body + '"')
    except Exception:  # noqa: BLE001
        # 退化为手工反转义
        body = body.replace("\\/", "/").replace('\\"', '"').replace("\\n", "\n").replace("\\t", "\t")
        return re.sub(r"\\u([0-9a-fA-F]{4})", lambda x: chr(int(x.group(1), 16)), body)


# ------------------------------------------------------------- text clean ----

# PDF 版面页码：如「— 16 —」「- 3 -」「—16—」，会插在句子中间阻断「标签…数值」匹配
PAGE_MARK = re.compile(r"\s*[—–－\-―]+\s*\d{1,3}\s*[—–－\-―]+\s*")
# 页脚独立页码行
PAGE_LINE = re.compile(r"(?m)^\s*\d{1,3}\s*$")


def clean_text(text: str) -> str:
    t = PAGE_MARK.sub(" ", text)
    t = PAGE_LINE.sub(" ", t)
    return t


# ----------------------------------------------------------------- master ----

def load_master() -> list[dict]:
    with open(MASTER, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def target_cities(provinces: list[str]) -> dict[str, list[str]]:
    d: dict[str, list[str]] = {p: [] for p in provinces}
    for row in load_master():
        if row["province"] in d:
            d[row["province"]].append(row["city_name"])
    return d


def existing_filled() -> set[tuple[str, str, str]]:
    """V3 已填充的 (province, city, metric)，避免重复计入「本轮新增」。"""
    p = PROFILE_DIR / "CITY_METRICS_FILLED_CELLS_V3.csv"
    out: set[tuple[str, str, str]] = set()
    if not p.exists():
        return out
    with open(p, encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            out.add((r["province"], r["city_name"], r["metric"]))
    return out


# ------------------------------------------------------------------ write ----

def write_rows(path: Path, rows: list[dict], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in fieldnames})


def now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S")


def build_row(province: str, city: str, metric: str, hit: dict, *, source_title: str,
              source_url: str, org: str, year: int, method: str, admin_scope: str = "全市") -> dict:
    return {
        "province": province,
        "city_name": city,
        "metric": metric,
        "value": hit["value"],
        "raw_number": hit["raw_number"],
        "unit_original": hit["unit_original"],
        "unit_normalized": hit["unit_normalized"],
        "reference_year": year,
        "source_title": source_title,
        "source_url": source_url,
        "source_organization": org,
        "admin_scope": admin_scope,
        "extraction_method": method,
        "evidence_location": hit.get("evidence_location", "unknown"),
        "evidence_snippet": hit["evidence"],
        "footnote_suspect": hit.get("footnote_suspect", False),
        "match_rule": hit.get("pattern", ""),
        "retrieved_at": now(),
    }
