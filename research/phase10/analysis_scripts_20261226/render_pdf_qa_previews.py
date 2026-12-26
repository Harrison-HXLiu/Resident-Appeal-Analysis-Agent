"""Render key pages of the 5 PDFs to PNG for visual QA and assert key numbers appear in PDF text."""
import json
import os
import fitz

WORK = r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research"
DELIV = os.path.join(WORK, "deliverables")
PDF_DIR = os.path.join(DELIV, "PDF版报告")
OUT_PNG = os.path.join(WORK, "outputs", "pdf_qa_previews")
os.makedirs(OUT_PNG, exist_ok=True)

targets = [
    ("全国居民政策诉求数据质量与样本代表性评估报告.pdf", "169,369", 1),
    ("2026年度居民诉求数据补充与来源覆盖报告.pdf", "7,594", 3),
    ("重点城市数据质量专项复核报告.pdf", "深圳", 4),
    ("人民网与地方政府留言数据质量对比报告.pdf", "24", 4),
    ("六维城市属性定义与官方统计口径说明.pdf", "100", 6),
]

manifest = []
for fname, kw, page_guess in targets:
    p = os.path.join(PDF_DIR, fname)
    doc = fitz.open(p)
    full_text = "".join(doc[i].get_text("text") for i in range(doc.page_count))
    assert kw in full_text, f"keyword {kw} not found in PDF text of {fname}"
    # find page containing keyword (prefer later pages for specific values)
    found_page = 0
    for i in range(doc.page_count):
        if kw in doc[i].get_text("text"):
            found_page = i
            break
    for label, pno in (("cover", 0), ("kwpage", found_page)):
        page = doc[pno]
        pix = page.get_pixmap(dpi=110)
        out_png = os.path.join(OUT_PNG, f"{os.path.splitext(fname)[0][:12]}_{label}_p{pno+1}.png")
        pix.save(out_png)
        manifest.append({"pdf": fname, "page": pno + 1, "png": out_png, "text_chars_on_page": len(page.get_text("text"))})
    print(fname, "pages=", doc.page_count, "keyword", kw, "first on page", found_page + 1, "text total chars=", len(full_text))
    doc.close()

with open(os.path.join(WORK, "outputs", "pdf_qa_render_manifest.json"), "w", encoding="utf-8") as f:
    json.dump(manifest, f, ensure_ascii=False, indent=2)
print("PDF_QA_RENDERS_SAVED", len(manifest))
