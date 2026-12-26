import json
import os
import re
import subprocess

WORK = r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research"
SCRIPTS = os.path.join(WORK, "scripts")
DELIV = os.path.join(WORK, "deliverables")
PDF_DIR = os.path.join(DELIV, "PDF版报告")
os.makedirs(PDF_DIR, exist_ok=True)

PY = r"D:\Anaconda_envs\PulseWeave\python.exe"
SOFFICE = r"C:\Program Files\LibreOffice\program\soffice.exe"

env = dict(os.environ, PYTHONNOUSERSITE="1", PYTHONIOENCODING="utf-8")
builders = ["s11_report1_main.py", "s12_report2_2026supp.py", "s13_report3_keycities.py", "s14_report4_people.py", "s15_report5_sixdim.py"]

results = []
for b in builders:
    p = subprocess.run([PY, "-s", "-B", os.path.join(SCRIPTS, b)], capture_output=True, text=True, encoding="utf-8", errors="replace", env=env, timeout=180)
    if p.returncode != 0:
        print("BUILD FAILED", b, p.stderr[-2000:])
        raise SystemExit(1)
    s = p.stdout
    j = json.loads(s[s.index("{"):])
    results.append(j)
    print(b, "prose_cjk=", j["prose_cjk_paragraphs_only"], "body_cjk=", j["body_cjk_with_headings"], "full_cjk=", j["full_cjk_including_tables"], "qa=", j["qa_issues"], "img=", j["inline_images"], "tab=", j["tables"])

docx_files = [r["path"] for r in results]
p = subprocess.run([SOFFICE, "--headless", "--norestore", "--convert-to", "pdf", "--outdir", PDF_DIR] + docx_files, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=600)
print("soffice rc=", p.returncode)

pdf_summary = []
for dp in docx_files:
    pp = os.path.join(PDF_DIR, os.path.basename(dp).replace(".docx", ".pdf"))
    bts = open(pp, "rb").read()
    pages = len(re.findall(rb"/Type\s*/Page\b", bts))
    # verify EOF marker exists (complete pdf, not truncated)
    complete = b"%%EOF" in bts[-2048:]
    pdf_summary.append({"pdf": pp, "pages_estimated": pages, "eof_complete": complete, "size_bytes": len(bts)})
    print(os.path.basename(pp), "pages~", pages, "EOF_ok=", complete, "size_MB=", round(len(bts) / 1024 / 1024, 2))

json.dump({"docx": results, "pdf": pdf_summary}, open(os.path.join(WORK, "outputs", "s16_report_qa_summary.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=2)
