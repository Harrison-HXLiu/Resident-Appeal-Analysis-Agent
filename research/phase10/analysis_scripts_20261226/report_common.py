import os
import re
import sys
import json
from PIL import Image
from docx import Document

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import report_data as rd  # noqa: E402
from docx_helper import FormalDocBuilder  # noqa: E402

WORK = rd.WORK
REF = rd.REF
OUT = rd.OUT
TDIR = rd.TDIR
DELIV = rd.DELIV
CHARTS = os.path.join(OUT, "charts")


def load_ctx():
    d = rd.load_all(refresh_autodl=False)
    def lj(p):
        return json.load(open(p, encoding="utf-8"))
    d["acc"] = d["acc_fixed"]
    d["snap"] = lj(os.path.join(OUT, "delivery_snapshot_manifest.json"))
    d["deep"] = lj(os.path.join(OUT, "p10_deepseek_dryrun_result.json"))
    d["peo"] = lj(os.path.join(OUT, "p10_people_views_status.json"))
    d["people_v2"] = d["frozen"]["people_v2_samples"]
    d["sixdim_v9"] = d["frozen"]["sixdim_v9_candidate"]
    d["s6"] = lj(os.path.join(OUT, "s08_sixdim_official_audit.json"))
    d["ext"] = lj(os.path.join(REF, "external_sources_verified.json"))
    d["daily"] = lj(os.path.join(REF, "sql_daily_ledger.json"))
    d["w72"] = lj(os.path.join(REF, "P95_72H_WINDOW_STATUS_latest.json"))["window_72h"]
    d["w24"] = lj(os.path.join(REF, "P95_24H_WINDOW_ACCEPTANCE_latest.json"))["window_24h"]
    d["v3"] = lj(os.path.join(REF, "v3_research_frozen_dec26", "v3_research_inference_summary.json"))
    d["tx_health"] = lj(os.path.join(OUT, "s08_tencent_readonly_health.json"))
    d["cutoff_utc"] = d["frozen"]["cutoff_utc"]
    d["cutoff_bj"] = rd.utc_to_bj(d["cutoff_utc"])
    d["man_bj"] = rd.utc_to_bj(d["acc"]["manifest_built_at_utc"])
    return d


def make_builder(title, subtitle, meta):
    b = FormalDocBuilder(title, subtitle=subtitle, meta_line=meta)
    b.prose_only_parts = []
    return b


def P(b, text, indent=True):
    txt = str(text)
    b.p(txt, indent=indent)
    b.prose_only_parts.append(txt)
    return b


def H1(b, text):
    return b.h1(text)


def H2(b, text):
    return b.h2(text)


def B(b, text):
    b.bullet(text)
    b.prose_only_parts.append(str(text))
    return b


def T(b, headers, rows, widths=None, font_pt=9, caption=None):
    clean_rows = []
    for r in rows:
        clean_rows.append([("—" if (v is None or (isinstance(v, float) and v != v)) else v) for v in r])
    if widths:
        tot = float(sum(widths))
        widths = [round(15.6 * w / tot, 3) for w in widths]
    return b.table(headers, clean_rows, widths_cm=widths, font_pt=font_pt, caption_text=caption)


def FIG(b, fname, caption, max_w=6.05, max_h=8.6):
    p = os.path.join(CHARTS, fname)
    if not os.path.isfile(p):
        raise FileNotFoundError(p)
    with Image.open(p) as im:
        w, h = im.size
    ratio = h / w
    w_in = max_w
    if w_in * ratio > max_h:
        w_in = max_h / ratio
    b.image(p, caption_text=caption, width_in=round(w_in, 3))
    return p


def cjk_count(s):
    return len(re.findall(r"[\u4e00-\u9fff]", str(s)))


def prose_chars(b):
    return cjk_count("".join(getattr(b, "prose_only_parts", [])))


def save_and_qa(b, filename):
    path = os.path.join(DELIV, filename)
    b.save(path)
    doc = Document(path)
    texts = [p.text for p in doc.paragraphs]
    for t in doc.tables:
        for r in t.rows:
            for c in r.cells:
                texts.append(c.text)
    full = "\n".join(texts)
    bad_patterns = [
        (r"\bTODO\b|待填写|占位符|7,768\?", "placeholder_marker"),
        (r"118\.89\.164\.11|askpass|\.autodl_pw|password=|密码[:：]\s*\S+", "secret_or_server_ip"),
        (r"/root/autodl-tmp|/ssd/rads|D:\\\\Anaconda", "internal_server_path"),
        (r"\bNone\b|\bnan\b|\bNaN\b", "raw_none_or_nan"),
    ]
    issues = []
    for pat, label in bad_patterns:
        m = re.findall(pat, full)
        if m:
            # ignore English word None if inside URL? none of our URLs contain None/nan tokens as words
            issues.append((label, len(m), m[:3]))
    return {
        "path": path,
        "body_cjk_with_headings": b.body_chinese_char_count(),
        "prose_cjk_paragraphs_only": prose_chars(b),
        "paragraphs": len(doc.paragraphs),
        "tables": len(doc.tables),
        "inline_images": len(doc.inline_shapes),
        "full_cjk_including_tables": b.full_chinese_char_count(),
        "qa_issues": issues,
        "size_bytes": os.path.getsize(path),
    }
