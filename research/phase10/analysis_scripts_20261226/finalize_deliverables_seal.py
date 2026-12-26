"""Finalize clean formal deliverables directory and seal SHA256 manifest (local, reversible via archive)."""
import hashlib
import json
import os
import shutil
import time
import zipfile

import pandas as pd
import pyarrow.parquet as pq

WORK = r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research"
REF = os.path.join(WORK, "data_ref")
OUT = os.path.join(WORK, "outputs")
DELIV = os.path.join(WORK, "deliverables")
ARCH = os.path.join(OUT, "verification_archive_20261226")
os.makedirs(ARCH, exist_ok=True)


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


# 1. Move machine verification materials out of formal deliverables into archive (never delete)
jdir_src = os.path.join(DELIV, "核验记录JSON")
jdir_dst = os.path.join(ARCH, "核验记录JSON")
if os.path.isdir(jdir_src):
    if os.path.isdir(jdir_dst):
        for fn in os.listdir(jdir_src):
            shutil.move(os.path.join(jdir_src, fn), os.path.join(jdir_dst, fn))
        os.rmdir(jdir_src)
    else:
        shutil.move(jdir_src, jdir_dst)
    print("Moved 核验记录JSON to archive:", jdir_dst)

zip_src = os.path.join(DELIV, "统计分析_附表与报告复现脚本包.zip")
zip_arch = os.path.join(ARCH, "统计分析_附表与报告复现脚本包_Round1归档.zip")
if os.path.isfile(zip_src):
    if os.path.exists(zip_arch):
        os.remove(zip_arch)
    shutil.move(zip_src, zip_arch)
    print("Moved old script zip to archive")

# Copy consistency verification & frozen manifest JSON into archive (machine audit materials stay archived, not in formal root)
for src in (
    os.path.join(OUT, "frozen_consistency_verification.json"),
    os.path.join(OUT, "frozen_stats_manifest.json"),
    os.path.join(OUT, "pdf_qa_render_manifest.json"),
    os.path.join(OUT, "s16_report_qa_summary.json"),
    os.path.join(REF, "frozen_stats.json"),
    os.path.join(REF, "p10_unified_frozen_pack.json.sha256"),
):
    if os.path.isfile(src):
        shutil.copy2(src, os.path.join(ARCH, os.path.basename(src)))

# Build updated reproducibility script bundle INTO ARCHIVE (code only, leak-scanned)
import re
leak_re = re.compile(r"BEGIN [A-Z ]*PRIVATE KEY|(?:password|passwd)\s*=\s*['\"][^'\"\s]{4,}['\"]", re.I)
SCRIPTS = os.path.join(WORK, "scripts")
include_prefixes = ("s04_", "s07_", "s08", "s09_", "s10_", "s11_", "s12_", "s13_", "s14_", "s15_", "s16_", "d01_", "d02_", "d03_", "d04_", "d05_", "build_frozen_stats", "verify_frozen_", "p10_offline_bulletin_miner", "p10_target_", "autodl_v3_frozen_", "test_d02_", "render_pdf_qa", "finalize_deliverables_seal")
include_names = {"report_data.py", "report_common.py", "docx_helper.py", "autodl_collect_tech_pack.py", "autodl_export_hosts_robots.py", "build_frozen_stats.py"}
zip_new_arch = os.path.join(ARCH, "统计分析_附表与报告复现脚本包_20261226更新归档.zip")
zf_files = []
for fn in sorted(os.listdir(SCRIPTS)):
    if not fn.endswith(".py"):
        continue
    if fn.startswith(include_prefixes) or fn in include_names:
        txt = open(os.path.join(SCRIPTS, fn), encoding="utf-8").read()
        assert not leak_re.search(txt), f"leak pattern in {fn}"
        zf_files.append(fn)
with zipfile.ZipFile(zip_new_arch, "w", compression=zipfile.ZIP_DEFLATED) as zf:
    for fn in zf_files:
        zf.write(os.path.join(SCRIPTS, fn), arcname=fn)
print("Updated reproducibility zip archived with scripts:", len(zf_files))

# 2. Copy independent candidate datasets into formal deliverables subfolder (actual constructed datasets!)
CAND_DIR = os.path.join(DELIV, "独立候选数据集(未发布_供验收)")
os.makedirs(CAND_DIR, exist_ok=True)

V2_DIR = os.path.join(REF, "dedupe_v2")
V2_R = os.path.join(REF, "dedupe_v2_report")
GEO_DIR = os.path.join(REF, "geo_candidates_v2")
SIX_DIR = os.path.join(REF, "sixdim_v9_candidate")

copy_specs = [
    # (src_full_path, dst_name, description)
    (os.path.join(V2_DIR, "v2_all_records_flags.parquet"), "01_去重V2_原始全集标记表_4582548行.parquet", "全部原始身份记录保留并附去重标记（原始全集未删任何行）"),
    (os.path.join(V2_DIR, "v2_representatives.parquet"), "02_去重V2_代表记录集_2667222行.parquet", "高置信去重后的代表记录候选数据集（全国/城市/年月/主题重算底表）"),
    (os.path.join(V2_DIR, "v2_duplicate_mapping.parquet"), "03_去重V2_非代表重复映射表_1915326行.parquet", "非代表重复行→代表行的逐条映射（含双方文件fid、规则码）"),
    (os.path.join(V2_DIR, "v2_uncertain_records.parquet"), "04_去重V2_不确定记录保留表_54823行.parquet", "证据冲突或疑似模板记录，100%保留未删（is_rep全为True）"),
    (os.path.join(V2_R, "v2_city_dedupe_comparison_289.csv"), "05_去重V2_289城市与旧s03口径对比表.csv", "每城原始行数、s03唯一组数、V2代表数与差值对比"),
    (os.path.join(V2_R, "v2_national_year_before_after.csv"), "06_去重V2_全国年度前后对比.csv", "全国按有效年份去重前后数量对比"),
    (os.path.join(V2_R, "v2_national_month_2026_before_after.csv"), "07_去重V2_2026月度前后对比_全口径.csv", "2026年1—12月去重前后月度合计（月度之和严格等于年度值）"),
    (os.path.join(V2_R, "v2_month_2026_in289_elig_before_after.csv"), "08_去重V2_2026月度前后对比_289统计资格口径.csv", "289名单内统计资格2026月度前后对比"),
    (os.path.join(V2_R, "v2_l1_before_after.csv"), "09_去重V2_一级主题前后重算对比.csv", "L1一级主题去重前后重算（历史冻结V3标签）"),
    (os.path.join(V2_R, "v2_l2_before_after.csv"), "10_去重V2_二级主题前后重算对比.csv", "L2二级主题去重前后重算"),
    (os.path.join(V2_R, "v2_ctype_before_after.csv"), "11_去重V2_诉求类型前后重算对比.csv", "诉求类型去重前后重算"),
    (os.path.join(V2_R, "v2_top_source_file_copy_pairs.csv"), "12_去重V2_跨文件平行复制来源文件对TOP100.csv", "证明跨源文件复制关系的来源文件对重叠计数"),
    # Geo two independent city-scope datasets
    (os.path.join(GEO_DIR, "geo_289_caliber_candidates.parquet"), "13_地域_现有289口径候选数据集.parquet", "289口径独立候选数据集（含从UNKNOWN救回归入5个289内城市记录，附归位规则与原城市列）"),
    (os.path.join(GEO_DIR, "geo_extended_caliber_candidates.parquet"), "14_地域_扩展329单位口径候选数据集.parquet", "扩展329个地级单位（289+40个非289单位）独立候选数据集，未经确认不替换生产289名单"),
    (os.path.join(GEO_DIR, "geo_45_units_assignment_benefit.csv"), "15_地域_45个唯一可映射单位归位收益明细.csv", "45单位逐单位原始归位行数与V2代表归位行数（40个非289+5个289内精确区分）"),
    (os.path.join(GEO_DIR, "geo_extended_registry_329_candidates.csv"), "16_地域_扩展329候选城市名单及各口径规模.csv", "扩展研究候选城市名单（289官方+40扩展），仅研究候选不替换腾讯云名单"),
    (os.path.join(GEO_DIR, "geo_unassigned_residual_records.parquet"), "17_地域_未归位残余520条记录保留表.parquet", "未归属224,682条中归位224,162条后剩余520条未归位记录单独保留"),
    (os.path.join(GEO_DIR, "geo_misassigned_city_correction_candidates.parquet"), "18_地域_确认异地归属修正候选与质量标记表.parquet", "含潮州/杭州等确认异地记录的建议修正目标城市、证据基础与质量标记（不强改原归属）"),
    # Six-dim V9 candidate
    (os.path.join(SIX_DIR, "city_master_v9_candidate.csv"), "19_六维_V9独立候选底表_289城52列接口一致.csv", "V9六维候选底表CSV（列名顺序与V8生产完全一致，生产V8未改动）"),
    (os.path.join(SIX_DIR, "city_master_v9_candidate.parquet"), "20_六维_V9独立候选底表_289城52列接口一致.parquet", "V9六维候选底表Parquet（接口与V8一致）"),
    (os.path.join(SIX_DIR, "sixdim_v9_fill_evidence.csv"), "21_六维_V9补录证据明细_官方URL与原文句.csv", "17条补录/配对证据明细（每条附官方.gov.cn URL与证据原句、年份与人工核对说明）"),
    (os.path.join(SIX_DIR, "sixdim_v9_fill_evidence.parquet"), "22_六维_V9补录证据明细_Parquet.parquet", "17条补录证据明细Parquet版"),
]

manifest_rows_inner = []
total_copied = 0
for src, dst_name, desc in copy_specs:
    assert os.path.isfile(src), f"missing candidate source file {src}"
    dst = os.path.join(CAND_DIR, dst_name)
    shutil.copy2(src, dst)
    sz = os.path.getsize(dst)
    sha = sha256_file(dst)
    assert sha == sha256_file(src), f"copy hash mismatch for {dst_name}"
    # verify parquet readable & row count
    if dst_name.endswith(".parquet"):
        pf = pq.ParquetFile(dst)
        r_cnt = pf.metadata.num_rows
        r_txt = f"{r_cnt:,} 行"
    else:
        r_txt = f"{len(pd.read_csv(dst)):,} 行（CSV）"
    manifest_rows_inner.append({"文件名": dst_name, "规模": r_txt, "大小_字节": sz, "SHA256": sha, "内容说明": desc})
    total_copied += sz

fs = json.load(open(os.path.join(REF, "frozen_stats.json"), encoding="utf-8"))
fs_sha = sha256_file(os.path.join(REF, "frozen_stats.json"))

md_lines = [
    "# 独立候选数据集清单与使用边界说明（2026-12-26 统一冻结版）",
    "",
    "## 一、最重要的使用边界（请先阅读）",
    "1. **全部为独立候选成果，未改动任何生产数据**：腾讯云前端、Web/数据/后端容器、在审 8.3 候选、历史生产库以及六维生产 V8 底表均未修改、未重启、未热更新。原始本地历史仓库 parquet 文件也保持原样未动。",
    "2. **未经甲方书面发布确认，不得替换腾讯云 289 城市名单、历史库或线上统计口径**。本目录文件用于甲方直接验收、抽样复核、比较两套口径差异与后续合规发布准备。",
    "3. **去重数据集不把未验证潜在重复当删除量**：去重 V2 共构造 4 个互相守恒的文件——",
    "   - 原始全集标记表（4,582,548 行）＝代表记录集（2,667,222 行）＋非代表重复映射表（1,915,326 行）；",
    "   - 非代表排除的 1,915,326 行中 **99.16%（1,899,217 行）为跨源文件平行复制**（仅 16,109 行为同文件内由工单号/链接确认的重行）；",
    "   - 不确定记录（54,823 行，证据冲突或同模板疑点）**100% 保留在代表集中未删**（其 `is_rep` 全为 True，并在 `uncertain_codes` 列给出原因码）；",
    "   - 三规则：A1 原始工单号+提交日期+同城且正文哈希不冲突；A2 规范化详情链接一致且日期差≤2天无编号冲突；A3 跨源文件平行拷贝（≥2个不同源文件、非模板正文/标题、同正文同标题同日期同城市且无冲突的不同工单号/链接）。",
    "   - 旧 `s03` 纯正文哈希口径已复核：其 2,409,300 个分组数、4,672 跨市行、22,244 跨年行与当年 s03 原始结果逐位对账一致，但存在跨标题过压（如上饶被压成 124 组，V2 确认仅 44 条真实重复、代表 368 条）。",
    "4. **地域候选两套口径严格分区守恒**：",
    "   - A 289 口径集（4,357,982 行）+ B 扩展独有的 40 个非 289 单位集（224,046 行）+ C 未归位残余集（520 行）= 全集 4,582,548 行（V2 代表口径同样守恒：2,477,009 + 189,693 + 520 = 2,667,222）；",
    "   - 45 个可映射单位中 40 个不在 289 名单（224,046 行）、5 个本就在 289 名单（临沂/常州/十堰/三亚/营口共 116 行）；三亚救回 16 条历史年份记录（2026 年为 0）；",
    "   - 确认异地修正候选表中，潮州 60 条（40 指向揭阳、20 指向云浮）、杭州 V2 去重代表中 278 条（原始 561 条）均保留原归属并另给建议目标城市与质量标记，不擅自强改。",
    "5. **六维 V9 候选底表**：289 城、52 列与 V8 完全一致；补录 17 条证据（人口 M 配对 9 城使人口 M 缺失 178→169，六维全齐城市 93→100；人均 GDP 补台州 15→14、收入补阜新/内江 16→14、二产补包头/四平 16→14；单列常住补 3 城含三亚）。采用 V8 冻结切点给新补值打标，实测既有非空值改动 0、既有分组标签变动 0。城市规模 42 缺口坚守纪律未硬填，榆林因公报无户籍原句未拿非官方转载硬填。是否采用 V9、采用冻结还是动态切点，须甲方拍板。",
    "",
    "## 二、统一统计口径（与报告正文、附表同源）",
    f"- 冻结统计文件 `frozen_stats.json` SHA256：`{fs_sha}`（机器审计文件已归档于项目 outputs/verification_archive_20261226/，不占用正式交付根目录）。",
    f"- 在线暂存库指标统一取自显式 BEGIN 只读事务时点：`{fs['cutoff_utc']}`（北京时间 `2026-12-26 11:55:46`）；规范候选 release 固定为 `{fs['release_dir']}`（manifest 构建 `{fs['release_manifest_built_at_utc']}`），二者各自同源不同时混写。",
    f"- 2026 统计窗口：`2026-01-01` 至 `2026-12-26`（北京时间当日，剔除晚于当日的未来日期；历史库另有 84 条 post_date 字符串为 2026 但有效年份列 year=-1 的记录统一不计入有效年度）。",
    "",
    "## 三、文件清单与逐文件 SHA256（已实测校验）",
    "",
    "| 文件名 | 规模 | 大小(字节) | 内容说明 |",
    "|---|---|---|---|",
]
for r in manifest_rows_inner:
    md_lines.append(f"| `{r['文件名']}` | {r['规模']} | {r['大小_字节']:,} | {r['内容说明']} |")
md_lines += ["", "## 四、SHA256 哈希表（完整值）", ""]
for r in manifest_rows_inner:
    md_lines.append(f"- `{r['文件名']}`：`{r['SHA256']}`")
md_lines += [
    "",
    "## 五、快速加载示例（Python pandas/pyarrow）",
    "```python",
    "import pandas as pd",
    "rep = pd.read_parquet('02_去重V2_代表记录集_2667222行.parquet')",
    "m = rep[rep['is_rep']].groupby(['city_id', 'year'], observed=True).size()  # 可按需过滤 elig==True、in_289==True 等明确口径",
    "v9 = pd.read_csv('19_六维_V9独立候选底表_289城52列接口一致.csv', dtype={'reporting_city_id': str})",
    "```",
]
with open(os.path.join(CAND_DIR, "00_独立候选数据集清单与使用边界说明.md"), "w", encoding="utf-8") as f:
    f.write("\n".join(md_lines))
print("Candidate datasets copied & README written, files:", len(os.listdir(CAND_DIR)), "bytes:", total_copied)

# 3. Rebuild formal 交付文件清单与SHA256.csv covering ONLY formal deliverables (exclude the manifest file itself)
manifest_csv = os.path.join(DELIV, "交付文件清单与SHA256.csv")
entries = []
for root, dirs, files in os.walk(DELIV):
    dirs.sort()
    for fn in sorted(files):
        full = os.path.join(root, fn)
        rel = os.path.relpath(full, DELIV).replace("\\", "/")
        if rel == "交付文件清单与SHA256.csv":
            continue
        # verify JSON files inside deliverables? None should be in deliverables root outside our subfolder README & data files; assert no 核验记录 dir remains
        assert not rel.startswith("核验记录JSON"), "machine JSON dir must not remain in deliverables!"
        assert not rel.endswith("复现脚本包.zip"), "script zip must not remain in deliverables!"
        sz = os.path.getsize(full)
        sha = sha256_file(full)
        if rel.startswith("独立候选数据集"):
            cat = "独立候选数据集(未发布)"
        elif rel.startswith("PDF版报告"):
            cat = "正式报告PDF版"
        elif rel.endswith(".docx"):
            cat = "正式报告DOCX版"
        elif rel.endswith(".xlsx"):
            cat = "正式附表XLSX"
        elif rel.endswith(".csv"):
            cat = "正式附表CSV"
        else:
            cat = "说明文档"
        entries.append({"相对路径": rel, "文件类别": cat, "大小_字节": sz, "SHA256": sha})
entries.sort(key=lambda x: x["相对路径"])
pd.DataFrame(entries).to_csv(manifest_csv, index=False, encoding="utf-8-sig")

# Read-back verify manifest matches every file's sha256 and count
back = pd.read_csv(manifest_csv)
all_actual = []
for root, dirs, files in os.walk(DELIV):
    for fn in files:
        full = os.path.join(root, fn)
        rel = os.path.relpath(full, DELIV).replace("\\", "/")
        if rel != "交付文件清单与SHA256.csv":
            all_actual.append(rel)
assert len(back) == len(all_actual), (len(back), len(all_actual))
for _, r in back.iterrows():
    fp = os.path.join(DELIV, r["相对路径"])
    assert os.path.isfile(fp) and sha256_file(fp) == r["SHA256"], f"manifest sha mismatch for {r['相对路径']}"

summary = {
    "sealed_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "formal_deliverable_files_excluding_manifest_csv": len(entries),
    "formal_deliverable_total_bytes": sum(e["大小_字节"] for e in entries),
    "candidate_subdir_files_incl_readme": len(os.listdir(CAND_DIR)),
    "archive_dir": ARCH,
    "archive_files_count": sum(len(fs_l) for _, _, fs_l in os.walk(ARCH)),
    "manifest_sha256_of_manifest_csv": sha256_file(manifest_csv),
    "deliverables_top_level_entries": sorted(os.listdir(DELIV)),
}
with open(os.path.join(ARCH, "deliverables_seal_summary.json"), "w", encoding="utf-8") as f:
    json.dump(summary, f, ensure_ascii=False, indent=2)
print("SEAL_OK", json.dumps(summary, ensure_ascii=False, indent=2))
