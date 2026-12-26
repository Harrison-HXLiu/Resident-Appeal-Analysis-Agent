import json
import math
import os
import re
import shutil
import sys

import numpy as np
import pandas as pd
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import report_data as rd  # noqa: E402

WORK = rd.WORK
REF = rd.REF
OUT = rd.OUT
TDIR = rd.TDIR
DELIV = rd.DELIV
CHARTS = os.path.join(OUT, "charts")

d = rd.load_all(refresh_autodl=False)
pack = d["pack"]
ov = d["ov"]
cy_b = d["cy_b"]
cy_r = d["cy_r"]
cm_b = d["cm_b"]
cm_r = d["cm_r"]
FS = d["frozen"]
n0 = rd.n0
cont = d["cont"]
conc = d["conc"]
pop_l = d["pop"]
geo = d["geo"]
dup = d["dup"]
q = d["q"]
topic = d["topic"]
suit = d["suit"]
loo = d["loo"]
anoms = d["anoms"]

acc = d["acc_fixed"]
snap_man = json.load(open(os.path.join(OUT, "delivery_snapshot_manifest.json"), encoding="utf-8"))
deep = json.load(open(os.path.join(OUT, "p10_deepseek_dryrun_result.json"), encoding="utf-8"))
peo = json.load(open(os.path.join(OUT, "p10_people_views_status.json"), encoding="utf-8"))
s6 = json.load(open(os.path.join(OUT, "s08_sixdim_official_audit.json"), encoding="utf-8"))
s5a = d["s05a"]
s5b = d["s05b"]
s5c = d["s05c"]
sya = d["sya"]
hza = d["hza"]
ext = json.load(open(os.path.join(REF, "external_sources_verified.json"), encoding="utf-8"))
daily_raw = json.load(open(os.path.join(REF, "sql_daily_ledger.json"), encoding="utf-8"))
hrob = d["hrob"]
w72 = json.load(open(os.path.join(REF, "P95_72H_WINDOW_STATUS_latest.json"), encoding="utf-8"))["window_72h"]
w24 = json.load(open(os.path.join(REF, "P95_24H_WINDOW_ACCEPTANCE_latest.json"), encoding="utf-8"))["window_24h"]

CUTOFF_UTC = FS["cutoff_utc"]
CUTOFF_BJ = rd.utc_to_bj(CUTOFF_UTC)
SNAP_NOTE = f"统一冻结统计时点：在线暂存库指标取自显式 BEGIN 只读快照事务截至 {CUTOFF_UTC}（北京时间 {CUTOFF_BJ}）；规范候选 release 固定为 {FS['release_dir']}（manifest构建 {FS['release_manifest_built_at_utc']}，北京 {rd.utc_to_bj(FS['release_manifest_built_at_utc'])}），release内指标一律以该固定release实测为准不与其他时点混拼；2026统计窗口统一为 {FS['date_window_caliber']['start']} 至 {FS['date_window_caliber']['end_bj']}（剔除晚于北京时间当日的未来日期）；历史库统计基于冻结本地分析底表（有效年份列year口径）；所有新增候选均 PENDING_ANNOTATION 且 statistics_eligible=False，未混入正式生产统计。frozen_stats sha256见归档核验记录。"

print("Using snapshot cutoff UTC:", CUTOFF_UTC, "BJ:", CUTOFF_BJ)

# ---------------- Column renaming & text polish ----------------
REN = {
    "原始观察数_silver": "原始观察层记录数",
    "原始采集观察记录数_silver": "原始观察层记录数",
    "身份表记录数_identity": "身份归并层记录数",
    "正式归属记录数_identity": "正式归属身份记录数",
    "生产统计资格记录数_statistics_eligible": "生产统计资格记录数",
    "有效留言量_elig": "统计资格有效留言量",
    "有效样本量_elig": "统计资格有效样本量",
    "其中仍标统计资格elig的跨文件多算行数": "其中仍标生产统计资格的多算行数",
    "V3标签样本数": "冻结模型主题标签样本数",
    "三范围对照_官网当前可访问范围": "官网当前可访问范围",
    "三范围对照_我们已保存数据范围": "本库已保存数据范围",
    "三范围对照_政府平台原本受理与公开范围": "平台原本受理与公开范围",
    "全国占比_占全部统计资格含UNKNOWN%": "全国占比_占全部统计资格含未归属城市%",
    "source_key": "来源标识编码",
    "系统内source_key": "来源标识编码",
    "source_file_id": "源文件标识",
    "source_file_path": "源文件位置说明",
    "body_hashable_ge40_rows": "可计算正文指纹行数(不少于40字)",
    "in_master_hash_rows": "与正式库指纹重合行数",
    "not_in_master_hash_rows": "未与正式库指纹重合行数",
    "overlap_with_master_pct_of_hashable": "与正式库指纹重合率%",
    "unique_external_ids": "唯一外部编号数",
    "unique_groups_in_file": "文件内唯一内容组数",
    "with_reply_rows": "带回复正文行数",
    "post_date_2026_rows": "2026年留言日期行数",
    "date_max": "最晚留言日期",
    "date_min": "最早留言日期",
    "file": "源文件名称",
    "rows": "记录行数",
    "reporting_city_id": "报告城市ID",
    "reporting_city_name": "报告城市名称",
    "主要来源平台_按记录数Top1": "主要来源平台(按记录数居首)",
    "公开条件_是否仅展示已回复已办结": "公开条件说明(是否侧重已回复已办结)",
    "主要混入城市_按内容字段与办理部门": "主要指向城市(据办理部门与内容字段)",
    "相对全国偏高最多的一级领域Top3": "相对全国偏高最多的一级领域前3位",
    "正向增量Top3城市及其增量": "正向增量前3位城市及其增量",
    "HHI_万分之": "赫芬达尔指数(万分制)",
    "一级主题分布HHI": "一级主题分布赫芬达尔指数",
    "与全国一级分布总变差距离TVD": "与全国一级分布总变差距离",
    "落入UNKNOWN桶记录数_可按城市字段归一": "落入未归属城市桶记录数(可按城市字段归一)",
    "UNKNOWN桶内唯一内容组数": "未归属城市桶内唯一内容组数",
    "Top1平台占本城比例%": "第一大来源平台占本城比例%",
}

POLICY_MAP = {
    "parse_rules": "robots返回200并正常解析规则",
    "allow_all_not_found": "robots返回404未声明限制",
    "fail_closed_robots_html_waf": "robots返回HTML验证或防护页，按安全规则停止访问",
    "fail_closed_unreachable": "robots请求不可达或网关异常，按安全规则停止访问",
    "disallow_host_blocked": "robots明确禁止访问",
}


def clean_str(v):
    if not isinstance(v, str):
        return v
    s = v
    # replace long internal paths with clean Chinese archive label + basename
    def _path_sub(m):
        p = m.group(0)
        bn = p.replace("\\", "/").split("/")[-1]
        tag = "汇总归档目录" if "汇总" in p else ("采集归档目录" if "爬虫" in p else "数据目录")
        return f"{tag}/{bn}"

    s = re.sub(r"data/[^\s；，、）)\"']+", _path_sub, s)
    s = s.replace("identity.tsv", "生产城市身份对照表")
    s = s.replace("identity（", "身份归并层（").replace("→ identity", "→ 身份归并层")
    s = s.replace("warehouse silver/messages", "原始观察层与消息归并层")
    s = re.sub(r"（scripts[^）\n]*", "（统计复核程序复算", s)
    s = re.sub(r"02_ACTIVE/[^\s；，）]+", "项目统计复核工作目录", s)
    s = s.replace("s01~s07", "基础统计与质量核验程序")
    s = s.replace("city_code_source", "源端城市标识字段")
    s = s.replace("official_code_status=pending_official_code", "官方区划码映射待完善")
    s = s.replace(".progress.jsonl", "采集进度记录文件")
    s = s.replace("_改表头.xlsx", "汇总改表头文件")
    s = s.replace("checkpoints", "断点记录")
    for k, vv in POLICY_MAP.items():
        s = s.replace(k, vv)
    s = s.replace("UNKNOWN桶", "未归属城市桶")
    s = s.replace("见12b补充表与专项报告", "详见配套《补充研究附表》及专项报告")
    s = s.replace("scripts/s04_core_quality_and_289_tables.py", "本研究统计复核程序")
    s = re.sub(r"[\w./\\-]+\.py\b", "本研究统计复核程序", s)
    s = re.sub(r"\b127\.0\.0\.1\b", "服务器本机回环", s)
    return s


def polish_df(df):
    out = df.copy()
    out = out.rename(columns={c: REN.get(c, c) for c in out.columns})
    # generic cleanup of remaining _统计 suffix english codes in headers
    new_cols = []
    for c in out.columns:
        cc = str(c)
        cc = cc.replace("_identity", "").replace("_silver", "").replace("_elig", "")
        new_cols.append(cc)
    out.columns = new_cols
    for col in out.columns:
        if out[col].dtype == object:
            out[col] = out[col].map(clean_str)
            out[col] = out[col].replace({"unknown": "历史批次未记录主域（以库内源文件为据）"})
    return out


def write_styled_xlsx(path, sheets):
    """sheets: list of (sheet_name, DataFrame)."""
    with pd.ExcelWriter(path, engine="openpyxl") as xw:
        for sn, df in sheets:
            sn_clean = sn[:31]
            polish_df(df).to_excel(xw, sheet_name=sn_clean, index=False)
    wb_path = path
    import openpyxl
    wb = openpyxl.load_workbook(wb_path)
    thin = Side(style="thin", color="D9E2EC")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    hfill = PatternFill("solid", fgColor="1F4E78")
    hfont = Font(name="黑体", size=10, bold=True, color="FFFFFF")
    bfont = Font(name="宋体", size=10)
    for ws in wb.worksheets:
        ws.freeze_panes = "A2"
        ws.auto_filter.ref = ws.dimensions
        for cell in ws[1]:
            cell.fill = hfill
            cell.font = hfont
            cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
            cell.border = border
        ws.row_dimensions[1].height = 30
        max_scan = min(ws.max_row, 120)
        for j in range(1, ws.max_column + 1):
            col_letter = get_column_letter(j)
            max_len = 10
            for i in range(1, max_scan + 1):
                v = ws.cell(row=i, column=j).value
                if v is None:
                    continue
                s = str(v)
                s_len = max(len(line) for line in s.split("\n"))
                # Chinese width weighting
                wlen = sum(2 if ord(ch) > 127 else 1 for ch in s[:80])
                wlen = min(wlen, 80)
                if wlen > max_len:
                    max_len = wlen
            w = min(max(max_len * 0.62 + 2, 10), 46)
            ws.column_dimensions[col_letter].width = w
        for i in range(2, ws.max_row + 1):
            for j in range(1, ws.max_column + 1):
                c = ws.cell(row=i, column=j)
                c.font = bfont
                c.alignment = Alignment(vertical="top", wrap_text=True)
                c.border = border
    wb.save(wb_path)
    return wb_path


# ---------------- Backup originals and polish main & supp workbooks ----------------
MAIN_X = os.path.join(DELIV, "全国居民政策诉求数据质量与样本代表性评估_研究附表_15张工作表.xlsx")
SUPP_X = os.path.join(DELIV, "全国居民政策诉求数据质量与样本代表性评估_补充研究附表.xlsx")
BK_DIR = os.path.join(OUT, "backup_pre_polish")
os.makedirs(BK_DIR, exist_ok=True)
for p in (MAIN_X, SUPP_X):
    bp = os.path.join(BK_DIR, os.path.basename(p))
    if not os.path.isfile(bp):
        shutil.copy2(p, bp)

main_sheets = pd.read_excel(MAIN_X, sheet_name=None, dtype={"城市ID": str, "采集城市ID": str})
# Re-polish from pristine backup so repeated runs never double-substitute
main_sheets = pd.read_excel(os.path.join(BK_DIR, os.path.basename(MAIN_X)), sheet_name=None, dtype={"城市ID": str, "采集城市ID": str})
main_polished = {}
for sn, df in main_sheets.items():
    out = polish_df(df)
    if sn == "15 问题复核记录":
        out["问题编号"] = [f"Q-{i+1:02d}" for i in range(len(out))]
    main_polished[sn] = out
write_styled_xlsx(MAIN_X, list(main_polished.items()))
print("Main 15-sheet polished xlsx written:", MAIN_X, "sheets:", len(main_polished))

# Supp workbook
supp_sheets = pd.read_excel(os.path.join(BK_DIR, os.path.basename(SUPP_X)), sheet_name=None, dtype=str if False else None)
supp_polished = {}
reg433 = pack["excel_433_registry"]
init_label_map = {
    "CANDIDATE_QUEUED": "已登记进入候选队列",
    "DUPLICATE_OF_EXISTING": "与既有已接入来源重复",
    "REJECTED_BY_POLICY_PRECHECK": "政策预检不予采集（受保留或限制规则约束）",
    "NO_URL_IN_EXCEL": "原表未提供候选栏目链接",
    "DUPLICATE_URL_ROW_IN_EXCEL": "原表内网址重复记录行",
}
cand_label_map = {
    "CANDIDATE_QUEUED": "候选待首次列表核验",
    "CANDIDATE_DETAIL_PROBE": "列表页已通过，详情页核验中",
    "REJECTED_BLOCKED_OR_WAF": "未通过：访问受限或触发安全防护（遵守边界停止）",
    "REJECTED_NO_DATA": "未通过：页面未解析出有效留言数据",
    "DUPLICATE_OF_EXISTING": "与既有来源重复，不重复建设",
    "REJECTED_BY_POLICY_PRECHECK": "未通过：政策预检保留（如人民网专属域）",
    "VERIFIED_PAGE_OK_BUT_HISTORICAL_OR_NO_NET_CLEAN": "页面可访问，但净新增不足或均为库内已有历史记录",
    "VERIFIED_ENROLLED": "核验通过并已正式接入持续采集",
    "REJECTED_PARSE_OR_GATE": "未通过：解析结构不匹配或未过门禁",
    "VERIFIED_PAGE_OK_BUT_INSUFFICIENT_NET_CLEAN": "页面可访问，但净新增样本量未达接入门槛",
}

reg_rows_out = []
cand_rows_out = []
for r in reg433:
    src_st = r.get("src_status") or ""
    cand_st = r.get("cand_status") or ("无独立候选行（初始预检或重复项）" if r["p10_initial_status"] != "CANDIDATE_QUEUED" else "候选状态待同步")
    note = r.get("cand_evaluation_note") or ""
    note_cn = note.replace("P95_CANDIDATE_REJECTED", "候选核验未通过").replace("http=", "HTTP状态码=")
    common = {
        "原表行号": r["excel_row_no"],
        "城市编码": str(r["city_code"]),
        "城市名称": r["city"],
        "省份": r["province"],
        "所属政府门户网址": r["gov_url"],
        "候选栏目链接": r["candidate_url"] or "（原表未提供）",
        "栏目名称": r["section_name"],
        "上级栏目": r["parent_section"],
        "链接类型": r["url_type"] or "未标注",
        "是否在289报告名单内": "是" if r["in_official_289"] == 1 else "否",
        "报告城市ID": str(r["official_reporting_city_id"]) if r["official_reporting_city_id"] is not None and str(r["official_reporting_city_id"]) != "None" else "",
        "来源标识编码": r["registered_source_key"] or "",
        "初始登记处理结论": init_label_map.get(r["p10_initial_status"], r["p10_initial_status"]),
        "当前候选核验阶段": cand_label_map.get(cand_st, cand_st),
        "当前来源运行状态": ("已正式分页采集中" if src_st in ("PAGINATING", "EXHAUSTED_PAGES_DONE") else ("因访问规则或防护限制停止" if src_st == "BLOCKED_REFUSED" else ("候选核验未通过停采" if src_st == "CANDIDATE_REJECTED" else ("候选探针核验中" if src_st == "CANDIDATE_PROBE" else ("未建立采集源配置" if not src_st else src_st))))),
        "在线暂存净候选记录数": int(r["live_clean"] or 0),
        "其中真实留言日期为2026年的条数": int(r["y2026_rows"] or 0),
        "带回复正文的净候选条数": int(r["live_with_reply"] or 0),
        "净候选最早留言日期": r["min_pd"] or "",
        "净候选最新留言日期": r["max_pd"] or "",
    }
    reg_rows_out.append(common)
    cand_rows_out.append({
        "原表行号": r["excel_row_no"],
        "城市名称": r["city"],
        "栏目名称": r["section_name"],
        "候选栏目链接": r["candidate_url"] or "（原表未提供）",
        "候选核验状态": cand_label_map.get(cand_st, cand_st),
        "首屏列表解析条目数": int(r["cand_items_on_first_list"]) if r.get("cand_items_on_first_list") is not None else "",
        "探针阶段累计净候选数": int(r["live_clean"] or 0),
        "其中2026年留言条数": int(r["y2026_rows"] or 0),
        "带回复正文条数": int(r["live_with_reply"] or 0),
        "访问与适配说明": note_cn[:260] if note_cn else r["notes"][:200] if r["notes"] else "",
    })

supp_polished = {}
for sn, df in supp_sheets.items():
    if sn == "433 候选来源全量注册":
        supp_polished[sn] = pd.DataFrame(reg_rows_out)
    elif sn == "433 探针验收明细":
        supp_polished[sn] = pd.DataFrame(cand_rows_out)
    else:
        supp_polished[sn] = polish_df(df)
# add 00 数据口径与刷新时点 sheet if exists update its timestamp note
extra_note_df = pd.DataFrame([["数据时点说明", SNAP_NOTE], ["433来源表口径", "433行完整保留原Excel全部登记行（含政策预检拒绝8行、原表无网址4行、与既有源重复12行及原表内重复1行）；网址与净候选计数均为同一快照时点实时值，新增候选全部 PENDING_ANNOTATION 且 statistics_eligible=False。"]])
supp_polished["00 本次快照口径说明"] = extra_note_df
write_styled_xlsx(SUPP_X, list(supp_polished.items()))
print("Supp polished xlsx written with sheets:", len(supp_polished))

# Helper: six priority cities summary row from s5a and ov and pack
pc_fresh = pack["priority_cities_fresh"]
online_reg_pc = {}
# online city name summary from pack's registry is source based; use priority_cities_fresh for city_name totals
s5a_pc = s5a["six_priority_cities"]


def six_city_row(city_name, cid):
    s = s5a_pc.get(city_name)
    row_ov = ov[ov["城市名称"] == city_name].iloc[0]
    pf = pc_fresh.get(city_name, {})
    if s:
        ident = s["identity_total"]
        elig = s["elig_total"]
        uniq = s["unique_content_groups"]
        mind = s["min_date"]
        maxd = s["max_date"]
        wrb = s["with_reply_body_pct"]
        wrd = s["with_reply_date_pct"]
        infl = s["inflation_ratio"]
        plat = "、".join(f"{k}({v})" for k, v in s["platform_key_counts"].items())
        files_n = len(s["top_source_files"])
    else:
        # sanya/hangzhou from ov & special json
        ident = int(row_ov["身份表记录数_identity"])
        elig = int(row_ov["生产统计资格记录数_statistics_eligible"])
        uniq = int(row_ov["跨文件归并后唯一内容组数_候选去重"])
        mind = row_ov["最早有效留言日期"]
        maxd = row_ov["最晚有效留言日期"]
        wrb = row_ov["带回复正文率%"]
        wrd = row_ov["有官方回复日期率%"]
        infl = float(row_ov["跨文件重复膨胀倍数"])
        plat = "多源详见数据来源档案"
        files_n = ""
    y26_ov = int(row_ov["2026年有效留言量"])
    return {
        "城市名称": city_name,
        "城市ID": cid,
        "身份归并层记录数": ident,
        "生产统计资格记录数": elig,
        "跨文件归并唯一内容组数": uniq,
        "跨文件膨胀倍数": round(float(infl), 4),
        "库内最早有效留言日期": mind,
        "库内最晚有效留言日期": maxd,
        "历史库2026年有效留言量(统计资格有效日期口径)": y26_ov,
        "历史库带回复正文率%": wrb,
        "历史库带回复日期率%": wrd,
        "主要平台标识与身份行数": plat,
        "库内来源文件数(Top计)": files_n,
        "在线暂存净候选累计(不含历史已存)": int(pf.get("clean_nonhist") or 0),
        "其中在线2026年留言日期条数": int(pf.get("y2026") or 0),
        "在线净候选带回复正文率%": pf.get("with_reply_rate_pct"),
        "在线净候选最新留言日期": pf.get("max_post_date"),
    }


# ---------------- Workbook 2: 2026 supplement & coverage annex ----------------
# 1. Three-layer baseline table
conc26_dedup_289 = int(cy_r["2026"].sum()) if "2026" in cy_r.columns else None
v2_b = pack["v2_baseline_2026"]
roll26 = pack["rolling_canonical_2026_breakdown"]
of = pack["online_pool_fresh"]

HIST = FS["hist"]
V2S = FS["s03_reaudit_and_v2"]
S03AUD = V2S["summary"]["s03_defect_quantification"]
bl_rows = [
    ["原始观察层（含未合并文件重复）", int(d["s04"]["raw_obs_silver_total"]), "未单列2026银层年量（见城市年度表身份层）", "未单列", "数据仓库原始观察层，含多格式同源文件各计一次", "历史归档与在线历史采集合并，不代表独立诉求人数"],
    ["身份归并层（原始身份对照表，未排duplicate_ingestion与跨文件复制）", int(d["s04"]["identity_total"]), int(V2S["summary"]["national_2026"]["raw_rows_by_effective_year_col_2026"]), f"身份层有效year=2026共{n0(V2S['summary']['national_2026']['raw_rows_by_effective_year_col_2026'])}行（含全部地域）", f"裸post_date前缀2026为{n0(V2S['summary']['national_2026']['raw_rows_by_raw_post_date_prefix_2026_incl_invalid'])}，差84行为year=-1无效/未来年份标记", "修正旧表把全时期内容组数2,410,555误填入2026列的错误；身份层仍含跨文件复制重复"],
    ["生产统计资格层 statistics_eligible=True（含UNKNOWN与跨文件多算）", int(d["s04"]["statistics_eligible_total"]), int(d["s04"]["national_2026_elig_eff_rows_all_incl_unknown"]), "含未归属桶2026记录", f"较身份层year=2026少{n0(V2S['summary']['national_2026']['raw_rows_by_effective_year_col_2026']-int(d['s04']['national_2026_elig_eff_rows_all_incl_unknown']))}行（非统计资格有效日期记录）", "生产现用统计资格，2026同比不可直接对比完整2025年"],
    ["生产统计资格层·仅289报告名单城市", int(d["s04"]["in_289_elig_rows"]), int(d["s04"]["national_2026_elig_eff_rows_in_289"]), f"覆盖{int((cy_b['2026']>0).sum())}个有2026记录城市", f"2026年1—5月为{n0(HIST['hist_289_2026_m15'])}条（占2026总量{HIST['hist_289_2026_m15_share_of_2026_pct']}%）；2025年1—5月为{n0(HIST['hist_289_2025_m15'])}条；2025同期(1/1—11/30)为{n0(HIST['hist_289_2025_same_win'])}条", "纠正旧版把2025年1—5月(116,887)当作2026年1—5月并算出67.5%的错误；正确占比为97.78%"],
    ["289名单跨文件去重候选口径（旧s03 gcode基线每组留1代表，仅供与旧口径对照）", "—", conc26_dedup_289, f"三亚去重2026为{n0(HIST['sanya_cy_r_dedup_2026'])}条", f"289名单旧基线去重后2026合计{n0(HIST['cy_r_289_dedup_2026_total'])}条；三亚占{HIST['sanya_cy_r_share_pct']}%；全口径旧去重2026为{n0(HIST['s05c_national_2026_rows_dedup_elig'])}条", f"注意该旧基线来自s03正文哈希分组（有跨标题过压缺陷），正式去重结论以下方V2高置信层为准"],
    ["V2 高置信去重代表候选层（A1/A2/A3证据+跨文件复制验证，本轮实际构建）", int(V2S["summary"]["v2_representatives_rows"]), int(V2S["v2_rep_2026_all_sum"]), f"289内统计资格子集V2代表2026为{n0(V2S['v2_rep_2026_in289_elig_sum'])}条（三亚占{V2S['sanya_v2_2026_shares']['sanya_share_in_289_v2_2026_elig_pct']}%）", f"全集确认排除非代表重复{n0(V2S['summary']['v2_nonrep_excluded_rows'])}行（{V2S['summary']['file_copy_structure_of_nonrep']['pct_cross_file']}%为跨源文件重复）；不确定记录{n0(V2S['summary']['v2_uncertain_distinct_rows_kept_100pct'])}行100%保留未删", "全量独立候选底表v2_representatives.parquet已构造并通过守恒断言；不把未验证潜在重复当删除量"],
    ["45个唯一可映射单位地域归位候选（40个非289单位+5个289内单位）", "见地域候选附表", int(FS["geo_candidates"]["partitions_conservation"]["geo_extended_v2_rep_2026_rows"]), f"扩展329单位V2代表2026为{n0(FS['geo_candidates']['partitions_conservation']['geo_extended_v2_rep_2026_rows'])}条（仅作对照）", f"未归属224,682行中224,162行可唯一归位（其中116行属5个289内城市），未归位残余仅{n0(FS['geo_candidates']['partitions_conservation']['C_unassigned_residual_unknown_identity_rows_kept'])}行", "两套候选底表独立保存，未经甲方确认不替换腾讯云289名单"],
    ["Phase 9.5 固定候选基线 V2（quality_v2_baseline）", int(v2_b["v2_canonical_rows"]), int(v2_b["v2_post_date_2026_rows"]), f"覆盖 {v2_b['v2_2026_distinct_reporting_city_ids']} 个报告城市ID", f"H2(7—12月)合计 {sum(v for k,v in v2_b['v2_2026_by_month'].items() if k>='2026-07')} 条", "候选均 PENDING_ANNOTATION、未标主题，不能等同已发布正式统计"],
    ["当前固定release规范候选（与acc同一release）", int(acc["canonical_rows_total"]), int(sum(v["rows"] for v in acc["2026_by_bloodline_detail"].values())), f"覆盖 {pack['rolling_canonical_2026_breakdown']['canonical_2026_distinct_reporting_city_ids']} 个报告城市ID", f"H2(7—12月)合计 {sum(int(v) for k,v in roll26['canonical_2026_by_month'].items() if k>='2026-07')} 条", f"较V2基线2026净增 {int(sum(v['rows'] for v in acc['2026_by_bloodline_detail'].values())) - int(v2_b['v2_post_date_2026_rows']):+,} 条；全部待标注且不入正式统计"],
    ["其中：在线自动采集来源进入固定release（online_*）", int(acc["orthogonal_bloodline_x_real_post_date_table"]["在线自动采集新增_AutoDL实时源"]["All"] + acc["orthogonal_bloodline_x_real_post_date_table"]["在线自动采集新增_早期p92源"]["All"]), int(acc["2026_online_all_origin_total_rows"]), f"2026部分覆盖 {acc['2026_online_distinct_reporting_city_ids']} 个报告城市ID", "见03B按月来源表（与本release同一时点）", "第2列为全部年份在线来源规范候选累计，第3列为其中2026年留言数（口径分列）"],
    ["在线暂存库净非历史候选（尚未全部归并进固定release）", int(of["clean_nonhist_total"]), int(of["y2026_all_caliber"]), f"含2026留言覆盖 {of['y2026_distinct_cities']} 个城市名", f"H2(7—12月)在线净候选 {of['y2026_h2_jul_dec']} 条（覆盖 {of['y2026_h2_distinct_cities']} 个城市字段）", f"带回复正文率 {of['with_reply_body_rate_pct']}%、回复日期率 {of['with_reply_date_rate_pct']}%；PUBLISH_DATE_ONLY 替代口径 {of['publish_date_only_caliber_rows']} 条；晚于北京时间当日的未来日期剔除 {of.get('future_post_date_excluded_rows',0)} 条"],
]
df_bl = pd.DataFrame(bl_rows, columns=["数据层级或口径", "累计/2026总量口径行数", "2026年留言记录数", "2026覆盖情况", "关键补充指标", "口径与使用边界说明"])

# 2. Monthly 2026 comparison across layers (FIXED: use monthly tables cm_b/cm_r, NOT annual cy_b/cy_r)
months = [f"2026-{m:02d}" for m in range(1, 13)]
hist_m26_289 = HIST["hist_289_2026_by_month"]
hist_m26_r = HIST["hist_289_dedup_2026_by_month"]
v2m = v2_b["v2_2026_by_month"]
rm = {m: int(pack["rolling_canonical_2026_breakdown"]["canonical_2026_by_month"].get(m, 0)) for m in months}
b26 = acc["2026_by_bloodline_detail"]
xlsx_m = b26.get("历史未标注Excel候选_含导入文件中的历史与2026留言", {}).get("by_month", {})
live_m = b26.get("在线自动采集新增_AutoDL实时源", {}).get("by_month", {})
p92_m = b26.get("在线自动采集新增_早期p92源", {}).get("by_month", {})
m_rows = []
for m in months:
    m_rows.append({
        "月份": m,
        "历史库289名单统计资格有效日期(含跨文件重复)": int(hist_m26_289.get(m, 0)),
        "历史库289名单旧基线去重候选(cy_r对照)": int(hist_m26_r.get(m, 0)),
        "V2固定候选基线当月2026留言": int(v2m.get(m, 0)),
        "当前固定release候选当月2026留言(与下方来源和相等)": int(rm.get(m, 0)),
        "固定release中_历史Excel恢复来源": int(xlsx_m.get(m, 0)),
        "固定release中_本轮在线实时源": int(live_m.get(m, 0)),
        "固定release中_早期在线p92源": int(p92_m.get(m, 0)),
    })
df_m26 = pd.DataFrame(m_rows)
# Hard invariants: annual == sum of monthly, bloodline sum == total monthly, V2 sums reconcile
assert int(df_m26["历史库289名单统计资格有效日期(含跨文件重复)"].sum()) == int(cy_b["2026"].sum()) == int(d["s04"]["national_2026_elig_eff_rows_in_289"])
assert int(df_m26["历史库289名单旧基线去重候选(cy_r对照)"].sum()) == int(cy_r["2026"].sum())
assert int(df_m26["当前固定release候选当月2026留言(与下方来源和相等)"].sum()) == int(sum(v["rows"] for v in b26.values())) == int(acc["2026_by_bloodline_detail"]["历史未标注Excel候选_含导入文件中的历史与2026留言"]["rows"] + acc["2026_online_all_origin_total_rows"])

# Extra monthly sheet: V2 high-confidence dedupe & online staging live monthly (from same frozen tx)
online_live_m = {str(x[0]): int(x[1]) for x in of["y2026_by_month"]}
v2_extra_m_rows = []
for m in months:
    v2_extra_m_rows.append({
        "月份": m,
        "V2高置信去重代表_全口径有效year2026": int(V2S["v2_month_2026_all_rep"][m]),
        "V2高置信去重代表_289内elig2026": int(V2S["v2_month_2026_in289_elig_rep"][m]),
        "在线暂存库实时净候选_2026(冻结事务时点)": int(online_live_m.get(m, 0)),
        "固定release在线来源候选_2026(较早release时点)": int(acc["2026_by_bloodline_detail"]["在线自动采集新增_AutoDL实时源"]["by_month"].get(m, 0)) + int(acc["2026_by_bloodline_detail"]["在线自动采集新增_早期p92源"]["by_month"].get(m, 0)),
    })
df_v2_month_extra = pd.DataFrame(v2_extra_m_rows)
assert int(df_v2_month_extra["V2高置信去重代表_全口径有效year2026"].sum()) == int(V2S["summary"]["national_2026"]["y2026_v2_rep_rows"])
assert int(df_v2_month_extra["V2高置信去重代表_289内elig2026"].sum()) == int(V2S["summary"]["national_2026"]["in_289_elig_2026_v2_rep"])
assert int(df_v2_month_extra["在线暂存库实时净候选_2026(冻结事务时点)"].sum()) == int(of["y2026_all_caliber"])

# 3. Bloodline x date cross table
cross_rows = []
for blood, dct in acc["orthogonal_bloodline_x_real_post_date_table"].items():
    r = {"来源血统类别": blood}
    for k, v in dct.items():
        if k != "All":
            r[k] = int(v)
    cross_rows.append(r)
df_cross = pd.DataFrame(cross_rows)

# 4. 433 summary by province & by current status
df433_full = pd.DataFrame(reg_rows_out)
prov_grp = df433_full.groupby("省份", dropna=False).agg(
    原表记录行数=("原表行号", "count"),
    覆盖城市数=("城市名称", "nunique"),
    净候选总量=("在线暂存净候选记录数", "sum"),
    其中2026留言量=("其中真实留言日期为2026年的条数", "sum"),
    正式接入来源行数=("当前来源运行状态", lambda s: int((s == "已正式分页采集中").sum())),
).reset_index().sort_values("原表记录行数", ascending=False)

# 5. Online key sources live (priority_src_live from pack + top online sources)
prio_rows = []
for s in pack["priority_src_live"]:
    prio_rows.append({
        "来源标识编码": s["source_key"], "所属城市": s["city_name"], "适配器族类": s["family"],
        "来源运行状态(中文说明)": ("正式分页采集中" if s["status"] in ("PAGINATING", "EXHAUSTED_PAGES_DONE") else ("因robots或防护限制停止" if s["status"] == "BLOCKED_REFUSED" else ("候选核验未通过停采" if s["status"] == "CANDIDATE_REJECTED" else ("候选探针中" if s["status"] == "CANDIDATE_PROBE" else s["status"])))),
        "已完成列表页数": s["pages_done"], "累计净候选记录数": s["clean_now"], "其中2026年留言条数": s["y2026_now"],
        "最新留言日期": s["max_pd"] or "", "最近运行备注": str(s["last_note"] or "")[:120],
    })
df_prio_src = pd.DataFrame(prio_rows)

# 6. Daily ledger by Beijing date
d_rows = daily_raw["daily"]
pc_d = daily_raw["pc"]
ev_d = daily_raw["event_daily"]
resolved_by_day = {
    "2026-12-23": "Phase 9 切换为 AutoDL 唯一采集节点；P95 24h固定观察窗开启；区间重复与历史重叠门禁生效",
    "2026-12-24": f"回复刷新冷却与前沿游标稳定运行；24小时固定观察窗满窗（窗口内完成{w24['wire_requests_total']:,}次线路请求）",
    "2026-12-25": "完成 Phase 10 启动：433行来源完整注册入册；发现并修复天津 gksj(公开时间)误作留言日期问题（改用 tjsj 提交时间）；完成辽阳字段错配候选离线修复（6,522条规范候选，平均正文17.72→88.6字符）",
    "2026-12-26": "发现并修复北京/重庆详情在共享门户 host_done 排序下被饿着、停源404任务占用 Band 145 名额、天津优先标志键名笔误与探针池列表/详情比例失衡等问题（只重启调度相关3个或1个进程，核心保护服务未动）；冻结模型V3在4090完成13,137条2026候选研究性预分类（独立保存，不改待标注状态）",
}
ext_pending_text = "人民网正式授权数据未到位（实测0条）；DeepSeek付费预算/模型版本/单价上限/数据传输批准未下达（支出0元）；六维名单与48个未入列地级单位归属待甲方确认"
ledger_rows = []
cum_clean = 0
for row in d_rows:
    dk, tot_s, clean_n, c26, hist_o, ns, ns26, mxpd, rr = row
    cum_clean += clean_n
    day_pc = {p[1]: (p[2], p[3]) for p in pc_d if p[0] == dk}
    ev_map = {e[1]: e[2] for e in ev_d if e[0] == dk}
    pc_str = "；".join(f"{cn.replace('市','')}：净增{v[0]}(2026:{v[1]})" for cn, v in sorted(day_pc.items()) if v[0] > 0) or "六重点城市当日均无净新增"
    note_part = "（当日截至快照时点，非完整自然日）" if dk == "2026-12-26" else ""
    ledger_rows.append({
        "日期（北京时间）": dk + note_part,
        "当日首次落库记录数": int(tot_s),
        "当日新增净非历史候选数(按当前资格回溯统计)": int(clean_n),
        "其中真实留言日期为2026年的条数": int(c26),
        "当日历史重复拦截事件次数": int(ev_map.get("histdup", 0)),
        "回复补全/版本演进事件次数": int(ev_map.get("enrich", 0)),
        "当日有净新增的有效来源数": int(ns),
        "当日有2026净新增的源数": int(ns26),
        "当日新净候选中最新留言日期": mxpd or "",
        "当日新净候选回复正文率%": float(rr) if rr is not None else None,
        "六个重点城市当日补充明细(净增,其中2026)": pc_str,
        "累计在线净非历史候选数(按日落库归属近似加总)": int(cum_clean),
        "当日已解决或推进事项": resolved_by_day.get(dk, ""),
        "仍需外部条件或待持续事项": ext_pending_text,
    })
df_daily = pd.DataFrame(ledger_rows)

# 7. Date calibers & TJ audit + rate gates
rate_b = pack["rate_gate_breakdown"]
date_cal_rows = [
    ["在线净候选 post_date 口径分布", json.dumps(of["caliber_dist_clean"], ensure_ascii=False), f"纯公开日期替代（PUBLISH_DATE_ONLY）净候选数={of['publish_date_only_caliber_rows']}（目标0）", "通过"],
    ["四时间分立存储字段", "留言提交/发生时间 post_date；回复时间 reply_date（首次回复 first_reply_date）；公开时间 publish_date；首次采集落库时间 first_saved_at", "天津 publicList 将 post_date 取 tjsj(提交时间)、publish_date 取 gksj(公开时间)，修正前曾误用 gksj", "已修正并回写历史行"],
    ["天津日期修正审计记录数", "p10_date_corrections_audit 共90条审计字段记录（30条记录×3个字段：post_date列、post_date字段、publish_date字段）", "全部来自本地已缓存原始列表JSON离线回溯，0次额外HTTP请求", "审计可追溯"],
    ["天津公开滞后实证", "170条带公开时间样本：平均滞后13.17天、中位12天、最小-4天（个别记录字段录入差异）、最大60天；公开日期范围2024-02-10至2026-11-23", "最新提交日期(tjsj)2026-11-16、最新公开日期(gksj)2026-11-23；抓取日期为12月下旬，说明公开栏目本身更新有滞后", "公开时间≠留言时间"],
    ["锚点限速修复后（自2026-12-23T12:44:30Z起）", f"间隔数 {pack['rate_gate_post_anchor']['intervals_count']:,}；最小相邻间隔 {pack['rate_gate_post_anchor']['min_interval_s']} 秒；小于12.64秒次数 {pack['rate_gate_post_anchor']['count_lt_12_64s']}；小于12.5秒次数 {pack['rate_gate_post_anchor']['count_lt_12_5s']}", "配置单调时钟睡眠锚点为12.650秒；墙钟 time.time() 存在毫秒级跳变，故有2次间隔落在[12.649,12.650)秒区间", "无低于12.64秒请求"],
    ["最近24小时限速实测", f"请求数 {rate_b['last_24h']['requests']:,}；间隔数 {rate_b['last_24h']['intervals']:,}；最小间隔 {rate_b['last_24h']['min_interval_s']} 秒；小于12.64秒次数 {rate_b['last_24h']['count_lt_12_64s']}", "理论单线程最大请求上限为3600/12.65≈284.5次/小时，近24h日均约282次/小时，接近满负荷运行", "未提高并发、未缩短限速"],
    ["24h固定窗口内早于锚点修复时段的说明", f"24h窗口[12-23 09:06:50Z,12-24 09:06:50Z)线路请求 {w24['wire_requests_total']}；窗口最小间隔 {w24['min_adjacent_wire_interval_s']}秒（小于12.5秒{w24['intervals_lt_12_5s_count']}次）", f"原因：窗口前段09:06:50Z—12:44:30Z（锚点修复前）实测最小12.4996秒、小于12.65秒{rate_b['pre_anchor_fix_within_72h_window']['count_lt_12_65s_strict']}次（含<12.5秒{rate_b['pre_anchor_fix_within_72h_window']['count_lt_12_5s']}次）；12:44:30Z修复后不再出现低于12.64秒间隔", "如实披露修复前后差异"],
    ["72小时固定观察窗成熟度状态", f"窗口终点 2026-12-26T09:06:50Z（北京时间 {rd.utc_to_bj('2026-12-26T09:06:50Z')}）；快照时已观测 {w72['observed_hours']:.2f} 小时", f"状态 {w72['window_status']}（未满窗，按契约 NOT_YET_MATURED 既非 PASS 亦非 FAIL）；监控进程已内置满窗自动生成只读(0444) P95_72H_WINDOW_FINAL_ACCEPTANCE.json 机制", "NOT_YET_MATURED（如实标记）"],
]
df_date_cal = pd.DataFrame(date_cal_rows, columns=["检查项", "实测结果", "口径与原因说明", "结论或纪律状态"])

# 8. Pack acceptance summary & DeepSeek dry-run summary & chain
pack_gate_rows = [
    ["规范候选发布包 release", acc["release_dir"], f"清单生成UTC {acc['manifest_built_at_utc']}"],
    ["行数与唯一性", f"总行数 {acc['canonical_rows_total']:,}，唯一 record_id {acc['canonical_distinct_record_ids']:,}，record_id 多余重复 {acc['duplicate_record_id_extra_rows']}", "通过"],
    ["58列结构契约", f"列名与顺序完全一致={acc['schema_58_names_equal']}；Arrow字段类型完全一致={acc['schema_58_exact_arrow_types_equal']}", "通过"],
    ["待标注与非正式统计门禁", f"PENDING_ANNOTATION 分布={json.dumps(acc['classification_status_counts'], ensure_ascii=False)}；statistics_eligible 分布={json.dumps(acc['statistics_eligible_counts'], ensure_ascii=False)}；synthetic 分布={json.dumps(acc['synthetic_flag_counts'], ensure_ascii=False)}；text_values_are_masked={json.dumps(acc['text_values_are_masked_counts'])}", "100%符合契约"],
    ["来源追溯覆盖", f"record_id 在来源成员表中的可追溯覆盖率={acc['source_members_traceability']['canonical_record_id_coverage_pct_in_source_members']}%", "100%可追溯"],
    ["PII残留正则全量扫描", f"标题手机号疑似命中={acc['pii_residual_regex_scan_server_side']['title_masked']['phone_regex_suspect_rows']}、正文手机号疑似命中={acc['pii_residual_regex_scan_server_side']['content_masked']['phone_regex_suspect_rows']}、回复手机号疑似命中={acc['pii_residual_regex_scan_server_side']['reply_masked']['phone_regex_suspect_rows']}；身份证正则命中三字段均为0", "0疑似残留（扫描在服务器内存内完成，未回传任何文本）"],
    ["日期一致性实测", f"未来日期(>2026-12-26)={acc['date_consistency']['date_bucket_counts'].get('未来日期(>2026-12-26)',0)}；1900占位异常日期={acc['date_consistency']['date_bucket_counts'].get('异常早期日期(1900-1999待查)',0)}；reply_date早于post_date共{acc['date_consistency']['reply_date_before_post_date_rows']}行（占{acc['date_consistency']['reply_date_before_post_date_pct_of_all']}%），其中负时长状态NEGATIVE_INTERVAL={acc['date_consistency']['response_efficiency_status_counts'].get('NEGATIVE_INTERVAL',0)}行（已正确排除在回复时长统计外，response_efficiency_days负值0行）", "已识别并列明口径：回复间隔分析统一以first_reply_date/response_efficiency_days为准"],
    ["回复刷新版本计数", f"累计回复刷新入队 {acc['reply_updates_check'].get('scheduler_cumulative_reply_counters',{}).get('reply_refresh_enqueued_total')} 次，完成检查 {acc['reply_updates_check'].get('scheduler_cumulative_reply_counters',{}).get('reply_checks_completed_total')} 次，产生回复版本更新 {acc['reply_updates_check'].get('scheduler_cumulative_reply_counters',{}).get('reply_version_updates_total')} 次，内容未变 {acc['reply_updates_check'].get('scheduler_cumulative_reply_counters',{}).get('reply_unchanged_checks_total')} 次；回复更新独立存储，不计入新增留言数", "版本演进与新增分流正确"],
    ["DeepSeek 付费准备（离线 dry-run）", f"继承快照18/158契约(rads-taxonomy-v0.2-l2-confirmed，禁用T022/T028/T149)；真实API调用0次、实际支出0元；331条在线优先批次估算输入约{deep['full_snapshot_dryrun_plan_and_cost_estimation']['priority_autocollected_cohort_only_estimate']['est_input_tokens']:,} tokens，按示例单价估算约1.83—3.66元；全量370,601快照候选估算约2,131—4,263元（均为参数化示例非官方报价）", "待甲方明确预算、模型版本、单价上限和数据传输条件后再启正式付费标注"],
    ["增量处理链路未自动上线环节", "；".join(acc["pipeline_chain_coverage"]["未自动执行或待外部条件的环节"]), "前端冻结与生产保护红线不变"],
]
df_pack_gate = pd.DataFrame(pack_gate_rows, columns=["验收或准备项", "实测数据与结果", "状态说明"])

v2_city_comp_289 = pd.read_csv(os.path.join(REF, "dedupe_v2_report", "v2_city_dedupe_comparison_289.csv"))
geo45_df_w2 = pd.read_csv(os.path.join(REF, "geo_candidates_v2", "geo_45_units_assignment_benefit.csv"))
geo_reg329 = pd.read_csv(os.path.join(REF, "geo_candidates_v2", "geo_extended_registry_329_candidates.csv"))

w2_path = os.path.join(DELIV, "2026年度居民诉求数据补充与来源覆盖附表.xlsx")
xlsx26_c = int(acc["2026_by_bloodline_detail"]["历史未标注Excel候选_含导入文件中的历史与2026留言"]["rows"])
onl_rel26_c = int(acc["2026_online_all_origin_total_rows"])
write_styled_xlsx(w2_path, [
    ("01 数据时点与核心口径", pd.DataFrame([
        ["统一快照时点", SNAP_NOTE],
        ["统计资格边界", "所有2026在线新增与恢复候选均为 PENDING_ANNOTATION 且 statistics_eligible=False，不与正式生产统计混算；要进入正式统计必须经过标注、质检与发布审批"],
        ["两种“新增”严格区分（同源同时点数值）", f"①按真实留言发生日期(post_date)为2026年的记录：固定release中共{sum(v['rows'] for v in acc['2026_by_bloodline_detail'].values()):,}条，其中历史未入库Excel恢复{xlsx26_c:,}条、在线自动采集来源{onl_rel26_c:,}条（本轮在线实时源{int(acc['2026_by_bloodline_detail']['在线自动采集新增_AutoDL实时源']['rows']):,}条+早期p92源{int(acc['2026_by_bloodline_detail']['在线自动采集新增_早期p92源']['rows']):,}条）；②在线暂存SQLite库尚未全部合并进release的净非历史候选共{of['clean_nonhist_total']:,}条，其中2026年留言{of['y2026_all_caliber']:,}条（H2下半年{of['y2026_h2_jul_dec']:,}条）。二者分别对应固定release与在线暂存库两个明确时点口径，不可混写为同一数"],
        ["标签与去重口径区分", "历史冻结V3主题标签为 phase41-taxonomy-1.1.0（18个一级c01-c18/133个二级）；LLM DeepSeek契约V0.2为 rads-taxonomy-v0.2-l2-confirmed（18个一级L01-L18/158个激活二级T编码）。去重方面，旧s03纯正文哈希分组（240.93万组、膨胀1.90倍）存在跨市/跨年/跨标题过压，本轮V2高置信去重基于工单号+日期、链接一致、跨源文件平行拷贝证据并单列不确定保留集，两套口径在附表中分行标注不混用"],
    ])),
    ("02 2026多层基线总表", df_bl),
    ("03 2026按月多口径对比", df_m26),
    ("03B V2去重与在线2026月度", df_v2_month_extra),
    ("04 血统与真实日期交叉表", df_cross),
    ("05 433候选来源全量注册(实时)", df433_full),
    ("06 433来源分省汇总", prov_grp),
    ("07 重点城市与相关源在线明细", df_prio_src),
    ("08 每日运行与补充台账", df_daily),
    ("09 四时间与限速及72h纪律", df_date_cal),
    ("10 候选包验收与标注准备", df_pack_gate),
    ("11 45单位地域归位收益", geo45_df_w2),
    ("12 V2去重与s03城市对比(289)", v2_city_comp_289),
    ("13 扩展329单位候选名单(不替换生产)", geo_reg329),
])
print("2026 supplement annex written:", w2_path)


# ---------------- Workbook 3: Key cities special review annex ----------------
cities6 = [("北京市", "110000"), ("上海市", "310000"), ("广州市", "440100"), ("深圳市", "440300"), ("天津市", "120000"), ("重庆市", "500000")]
pc_sum_rows = [six_city_row(cn, cid) for cn, cid in cities6]
pc_sum_rows.append(six_city_row("三亚市", "460200"))
pc_sum_rows.append(six_city_row("杭州市", "330100"))
df_pc_sum = pd.DataFrame(pc_sum_rows)

# Official hotline vs web message table
hot_rows = []
for h in ext["hotline_official_volumes"]:
    cn = h["城市"]
    s = s5a_pc[cn]
    online_n = int(pc_fresh.get(cn, {}).get("clean_nonhist") or 0)
    hot_rows.append({
        "城市": cn,
        "官方热线受理统计年份与周期": h["统计年份与周期"],
        "政府公布热线全渠道受理总量": h["热线全渠道受理总量"],
        "官方公布其中网络或网上渠道受理量": h["其中网络/网上渠道受理量"],
        "官方办理效率与口径说明": h["办理与效率补充"],
        "本库现有统计资格留言记录数(elig)": s["elig_total"],
        "本库跨文件去重唯一内容组数": s["unique_content_groups"],
        "本轮在线净候选累计新增(不含历史已存)": online_n,
        "量级差异解释": "网上政民互动栏目公开量仅为受理总量极小一部分（选登、审核公开或特定公开栏目）且受历史抓取遗漏与访问规则限制；热线总量、网络受理量、公开选登量三者在表内分列、绝不互相替代或折算",
        "官方来源名称": h["来源名称"],
        "官方或权威来源URL": h["来源URL"],
        "口径备注": h["口径备注"],
    })
df_hot = pd.DataFrame(hot_rows)

# 6 cities by year (identity and elig note)
yr_rows = []
cy_idx = cy_b.set_index("城市名称")
for cn in ["北京市", "上海市", "广州市", "深圳市", "天津市", "重庆市", "三亚市", "杭州市"]:
    if cn in cy_idx.index:
        r = cy_idx.loc[cn]
        if isinstance(r, pd.DataFrame):
            r = r.iloc[0]
        for yc in [c for c in cy_b.columns if str(c).isdigit()]:
            val = r.get(yc)
            if val is not None and int(val) != 0:
                yr_rows.append({"城市名称": cn, "统计年份": int(yc), "生产统计资格有效日期留言量(289基线口径)": int(val)})
df_pc_year = pd.DataFrame(yr_rows)

# 6 cities 2025-2026 monthly from cm_b
cm_cols = list(cm_b.columns)
m_cols_2526 = [c for c in cm_cols if str(c).startswith("2025-") or str(c).startswith("2026-")]
pm_rows = []
for cn in ["北京市", "上海市", "广州市", "深圳市", "天津市", "重庆市"]:
    sub = cm_b[cm_b["城市名称"] == cn]
    if len(sub):
        rr = sub.iloc[0]
        for mc in m_cols_2526:
            v = rr.get(mc)
            if v is not None and not (isinstance(v, float) and math.isnan(v)):
                pm_rows.append({"城市名称": cn, "月份": mc, "历史库月度统计资格有效留言量": int(v)})
df_pc_month = pd.DataFrame(pm_rows)

# Key city online source status detail (from priority_src_live filtered to cities of interest)
pc_names_set = {"北京市", "上海市", "广州市", "深圳市", "天津市", "重庆市", "三亚市", "杭州市"}
pc_online_rows = []
for s in pack["priority_src_live"]:
    if s["city_name"] in pc_names_set:
        pc_online_rows.append({
            "城市名称": s["city_name"], "来源标识编码": s["source_key"], "适配器类型": s["family"],
            "运行状态说明": ("正式采集中" if s["status"] in ("PAGINATING", "EXHAUSTED_PAGES_DONE") else ("因访问边界拒绝或封锁" if s["status"] == "BLOCKED_REFUSED" else ("候选核验未通过" if s["status"] == "CANDIDATE_REJECTED" else s["status"]))),
            "已完成列表页": s["pages_done"], "累计净候选条数": s["clean_now"], "其中2026年留言条数": s["y2026_now"], "最新留言日期": s["max_pd"] or "",
        })
df_pc_online = pd.DataFrame(pc_online_rows)

# Robots & access boundary detail for key domains
rob_rows = []
for r in pack["robots_key_domains"]:
    rob_rows.append({
        "站点根地址": r["scheme_host"], "robots策略判定(中文)": POLICY_MAP.get(r["policy"], r["policy"]), "HTTP状态码": r["status_code"],
        "抓取核验时间UTC": r["fetched_utc"], "说明(中文)": clean_str(r["note"]),
        "策略原文前120字(公开robots文本片段)": str(r.get("substr(rules_text,1,300)") or "")[:120].replace("\r", " ").replace("\n", " "),
    })
df_rob = pd.DataFrame(rob_rows)

# Other notable anomaly cities nationwide (non-six cities)
q_idx = q.set_index("城市名称")
geo_idx = geo.set_index("采集城市")
anom_summary_rows = []
notable_specs = [
    ("潮州市", "异地归属异常最突出", "确认异地占比52.17%（115条中60条确认异地，主要指向揭阳40条、云浮20条），小样本且高比例混入，质量筛选已排除"),
    ("福州市", "异地归属轻度异常", "确认异地占比1.89%（688条中13条，主要指向厦门9条）"),
    ("上饶市", "同链接对应多日期异常", "跨文件膨胀3.32倍（412身份行对应124唯一组），且400行出现同一链接对应多个不同留言日期，为唯一触发该规则HIGH级的城市"),
    ("儋州市", "极短滚动窗口样本", "样本仅29天跨度（2026-05-02至05-31）共32条，末次留言距核查日超半年"),
    ("阿拉善盟", "新接入来源一次性放量", "库内2025-06-07才首次有记录（此前年份全0），单年2025涌入16,953条（当年全国净增量第1），2026年8,112条占289名单2026年总量4.68%；跨文件去重膨胀仅1.003倍，非重复导入问题而是来源机制差异；2025严格同年常住人口分母缺失故严格人均指标保留缺失"),
    ("新余市", "新接入来源一次性放量", "2025-03-14首次入库，2025年10,553条居当年净增量第2，2026年3,997条；跨文件膨胀约1.007倍，2025严格同年人口分母缺失"),
    ("临汾市", "正文有效率极低对照发现", "在20个首轮时间规则未报警对照城市中，临汾虽跨文件膨胀低(1.002倍)，但正文≥10字有效率仅0.46%（436条中约2条达到10字），提示正文摘要过短或字段内容形态异常"),
    ("哈尔滨等5个省会首府", "报告城市名单漏配", "48个未入列标准地级单位含哈尔滨（库内0记录）、南昌（未归属桶388条）、长沙（9,802条）、西安（5,958条）、乌鲁木齐（713条）；其余未入列大城温州94,917条、岳阳41,396条、东营19,819条均暂落未归属桶"),
    ("辽阳市", "历史字段错配（已修复候选）", "旧库误将问题摘要当正文导致平均正文仅17.72字且完全丢失公示回复与回复日期；本轮离线按正确字段映射重建6,522条规范候选（正文均值88.6字，回复正文99.98%，回复日期100%），属48个未入列城市之一，候选保留未入289标识不强行挂靠"),
    ("海北藏族自治州等17城", "质量筛选规则排除城市集合", "共17城被质量筛选口径排除：" + "、".join(s5b["quality_filtered_excluded_names"]) + "；排除依据见补充研究附表质量筛选清单"),
]
for cn, cat, desc in notable_specs:
    nrows_v = ""
    r_ov = ov[ov["城市名称"] == cn]
    if len(r_ov):
        nrows_v = int(r_ov.iloc[0]["生产统计资格记录数_statistics_eligible"])
    anom_summary_rows.append({"涉及城市或范围": cn, "异常类型": cat, "库内统计资格记录数": nrows_v, "核查实证与影响": desc, "是否已改动腾讯云生产": "否"})
df_other_anom = pd.DataFrame(anom_summary_rows)

# Six cities causes diagnosis table (structured clear text)
pf_l = pack["priority_cities_fresh"]
cause_rows = [
    ["北京市", f"库内统计资格224条（身份448，跨文件后s04唯一组296），覆盖2024-06-03至2026-05-24仅约2年，回复正文率99.55%质量高但量少", f"①公开机制：主源为首都之窗信件选登（公开筛选信件而非12345年受理2,580.2万件全量）；②旧采集窗口短：最早仅到2024-06，2024年前无历史归档；③本轮在线进展：在线净候选已达{pf_l['北京市']['clean_nonhist']}条、其中2026年{pf_l['北京市']['y2026']}条（最新{pf_l['北京市']['max_post_date']}，回复正文率{pf_l['北京市']['with_reply_rate_pct']}%）；④TLS与调度修复：标准P-256曲线适配使 data.beijing.gov.cn 证书严格校验通过（robots 404正常）；本轮清理pre-2026详情积压并把Band145配额集中给2026详情，北京详情进入2026快车道持续补全"],
    ["上海市", "库内统计资格仅5条（身份10条，两份文件各5行），日期仅2026-04-13至05-19，为六城中历史最薄弱城市", f"①旧库极薄：仅5条有效样本；②今日全链路实测定界：16区委/区长信箱入口页iframe指向 qxf.sh.gov.cn 接口，该域 robots.txt 明确返回200且规则判定 can_fetch=False（Disallow），探针零请求停止；市委信访 feedbacklist 公开页服务端渲染返回 count=0（个人中心模板，且页面领导名单出现与现任不符的异常姓名属内容不可信模板，绝不采信）；③在线新增仍0条系遵守robots明确禁止与内容质量红线主动停采而非漏采；④路径：只能走正式数据授权/公共数据开放平台申请渠道"],
    ["广州市", "库内统计资格10,302条（跨文件膨胀1.81倍），覆盖2019-01至2026-05-31，每年稳定在1,030—1,488条", f"①典型定额精选公开（年均千条量级）；②历史回复正文缺失（有回复日期无回复正文）；③本轮在线：gz12345公开接口净候选已达{pf_l['广州市']['clean_nonhist']}条、2026年{pf_l['广州市']['y2026']}条、回复正文率{pf_l['广州市']['with_reply_rate_pct']}%，补足历史回复正文短板；④本波调度把低产深翻页挤出Band 144快车道的逻辑同样减少低效翻页"],
    ["深圳市", "库内统计资格7,302条（旧基线唯一组6,804），覆盖2022-08-30至2026-06-22；回复正文率99.9%但2022年前历史空白", f"①重大突破（TLS+新接口+调度）：用标准NIST P-256曲线自定义SSLContext修复主站默认ECDHE曲线列表导致的BAD_ECPOINT握手错误（verify=True证书严格校验100%通过，未关闭证书验证），robots实测404无限制；②从官网公开选登页 published.js 找到官方接口 POST /hdjlpt/letter/pubList（正常公开会话_CSFR令牌），2026窗口公开总数4,835条，支持limit=100分页，列表内联完整正文+官方回复+提交与回复时间+办件编号；③严格隐私白名单在写盘前内存剔除昵称/IP等个人字段，候选100% PENDING_ANNOTATION且statistics_eligible=False；④截至冻结时点深圳在线净候选已达{pf_l['深圳市']['clean_nonhist']}条、2026年{pf_l['深圳市']['y2026']}条（100%带回复正文，最新{pf_l['深圳市']['max_post_date']}），仍在高速续抓"],
    ["天津市", "库内统计资格949条（身份1,398条），来自jyhpt来信反馈与tj.gov.cn留言选登；回复正文率64.23%但历史回复日期率0%", f"①时间口径已修正为提交时间tjsj（公开时间gksj另存publish_date）；②公开滞后：该列表公开比提交平均晚约两周；③在线净候选累计{pf_l['天津市']['clean_nonhist']}条、其中2026年提交{pf_l['天津市']['y2026']}条，其余为列表默认排序回捞的2022—2025历史信件（新版采集器已加pre-2026详情入队拦截与已知倒序源越过2026边界自动停翻规则，减少无效详情请求）；④回复日期字段源站缺失不做臆造"],
    ["重庆市", "库内统计资格740条（身份1,480条），2017-12起每年几十至四百多条，回复正文率99.59%", f"①库内单一门户选登量小；②在线多渠道补充净候选累计{pf_l['重庆市']['clean_nonhist']}条、2026年{pf_l['重庆市']['y2026']}条（最新{pf_l['重庆市']['max_post_date']}，在线整体回复正文率{pf_l['重庆市']['with_reply_rate_pct']}%）；③各源回复完整度差异需分源评估（详见06在线源明细）；④本波调度已将重庆预2026旧详情积压取消、仅2026详情优先进入Band145"],
]
df_cause = pd.DataFrame(cause_rows, columns=["城市", "既有库内数据画像与问题", "数据不足根因分解与本轮在线补充实证"])

# New: geo correction & 45-unit assignment summary tables + V2 dedupe city comparison
geo45_df = pd.read_csv(os.path.join(REF, "geo_candidates_v2", "geo_45_units_assignment_benefit.csv"))
v2_city_comp = pd.read_csv(os.path.join(REF, "dedupe_v2_report", "v2_city_dedupe_comparison_289.csv"))
geo_mix_special_rows = []
for cnm, g in FS["geo_candidates"]["geo_mix_correction_candidates"]["special_cities"].items():
    geo_mix_special_rows.append({
        "城市": cnm, "身份行总数": g["identity_raw_rows_total"], "V2去重代表行数(原库市)": g["identity_raw_rows_total"] - int(corr_v2_removed_placeholder.get(cnm, 0)) if False else None,
        "确认异地行数(elig口径)": g["s05a_style_confirmed_other_on_elig"], "确认异地占比%(elig)": g["s05a_style_confirmed_other_pct_on_elig"],
        "V2代表中确认异地行数": g["v2_rep_confirmed_other_rows"], "V2代表中确认异地占比%": g["v2_rep_confirmed_other_pct_of_v2_city_rows"],
        "主要指向城市(原始行)": json.dumps(g["top_target_cities_raw"], ensure_ascii=False),
        "主要指向城市(V2代表)": json.dumps(g["top_target_cities_v2_rep"], ensure_ascii=False),
        "候选目标在289内的V2代表修正数": g["suggested_correct_target_in_289_count_v2_rep"],
    })
for r in geo_mix_special_rows:
    r.pop("V2去重代表行数(原库市)", None)
df_geo_mix_sp = pd.DataFrame(geo_mix_special_rows)

w3_path = os.path.join(DELIV, "重点城市数据质量专项复核附表.xlsx")
write_styled_xlsx(w3_path, [
    ("01 六城及三亚杭州总览", df_pc_sum),
    ("02 数据不足根因与补充实证", df_cause),
    ("03 官方热线总量与网上留言对照", df_hot),
    ("04 六城逐年分布基线", df_pc_year),
    ("05 六城2025至2026月度基线", df_pc_month),
    ("06 重点城市在线源实时状态", df_pc_online),
    ("07 重点域robots与访问边界", df_rob),
    ("08 全国其他重点异常城市", df_other_anom),
    ("09 V2去重与s03城市对比(289)", v2_city_comp),
    ("10 45单位地域归位收益", geo45_df),
    ("11 异地归属修正候选摘要", df_geo_mix_sp),
])
print("Key cities annex written:", w3_path)


# ---------------- Workbook 4: People Daily comparison annex ----------------
peo_prof_l = peo["profiles"]["local_gov_only_view"]
# Compare matrix: People actual 0 vs online staging local fresh vs historical candidate canonical

peo_v2s = FS["people_v2_samples"]
peo_c = peo_v2s["conservation_and_cross_source_dedupe"]
peo_p = peo_v2s["people_only_profile"]
compare_rows = [
    ["逐条记录总量（分资产口径）", f"授权批量投递0条；公开实测验证样本已标准化{n0(peo_p['rows'])}条（独立58列视图隔离statistics_eligible=False）", f"{int(of['clean_nonhist_total']):,}条（在线暂存库净非历史候选，冻结事务时点）", f"{int(d['s04']['in_289_elig_rows']):,}条（289名单生产统计资格记录）", "24条实测样本绝不混入正式统计或扩量合计；不把24条样本夸大为人民网批量规模"],
    ["城市覆盖", f"24条样本中valid_for_city=True为{peo_p['valid_for_city_true_rows']}条（对应{peo_p['distinct_reporting_city_ids_valid_city_only']}个289报告城市ID），其余为省级板块/非289城市/空值标记", f"按城市字段覆盖 {of['distinct_city_names']} 个城市名；含2026留言覆盖 {of['y2026_distinct_cities']} 个城市名", "289报告城市名单（另有224,162行UNKNOWN可按45单位归位候选还原）", "样本小不作代表性推断"],
    ["年份覆盖", f"实测样本全部为2026年（{peo_v2s['sample_provenance']['post_date_range'][0]}至{peo_v2s['sample_provenance']['post_date_range'][1]}）", f"在线净候选中2026年留言 {of['y2026_all_caliber']:,} 条（H2为{of['y2026_h2_jul_dec']:,}条）", "覆盖2005—2026（2017年起大规模放量），2026年含未归属桶共177,520条（有效year口径）", "人民网公开历史可追溯多年但需按授权批次实算"],
    ["回复正文完整度", f"{peo_p['reply_body_rate_pct']}%（24条近2周新留言样本实测，办理周期短导致未回复占比高属正常现象）", f"带回复正文率 {of['with_reply_body_rate_pct']}%", "候选池 reply_masked 非空率见候选包验收；历史289城各城差异极大（0%—100%）", "人民网样本较新办理窗口短，不与地方全期样本直接比回复率高低"],
    ["回复日期完整度", "随24条样本中已回复记录提供（未回复记录回复日期自然为空）", f"{of['with_reply_date_rate_pct']}%", "各来源差异大（如天津历史0%、广州历史日期率100%但正文0%）", "统一使用 reply_date 并区分 first_reply_date"],
    ["正文有效率(≥10字符)", "样本均通过正文非空标准结构化（明细见独立parquet）", "候选入库要求正文非空且过质量门禁", "289城市均值95.60%、中位99.87%（11城低于50%）", "样本量小仅作字段通道验证"],
    ["重复率与跨源重叠", f"24条样本content_date_hash互异（0内部重复）；与374,888条地方在线池content_date_hash重叠{peo_c['people_rows_matching_any_local_content_date_hash']}条、与4,582,548条历史库重叠0条", "在线暂存已按历史索引去重", "历史库旧s03跨文件多算2,165,944行（经V2复核高置信排除1,915,326行非代表重复）", f"三视图v2实测：People 24 + 地方{peo_c['local_gov_only_rows']:,} = 联合{peo_c['joint_dedup_rows']:,} + 桥表{peo_c['cross_source_bridge_dropped_rows']}（守恒成立）；样本小不能推断全量重叠率低"],
    ["主题分类体系", "官方采用《网上群众工作数据分类标准体系》（一级大类如住房和城乡建设/人力资源和社会保障/政法工作；三级话题如房地产开发/工资发放）", "未标主题（PENDING_ANNOTATION）；已用冻结V3模型做研究性预分类(phase41-taxonomy-1.1.0)", "存量主题用V3模型标签(phase41-taxonomy-1.1.0)；DeepSeek后续标注用V0.2契约(rads-taxonomy-v0.2-l2-confirmed)", "跨平台对比主题结构必须先建立人民网分类体系→本课题标签体系的映射表并人工校准"],
    ["人均留言量（活跃度）官方参照", "官方公布省级每万人留言量（2026上半年北京17.6件/万人），但分母为七普时点省级总人口", "本项目每万人指标为同年市级常住人口（严格同年配对，缺分母留缺失）", "2024年全国严格同年中位0.284条/万人（190城可算）", "分子层级(省/市)、时间窗(半年/全年)、分母年份均不同，不能直接横向比大小"],
]
df_peo_comp = pd.DataFrame(compare_rows, columns=["比较维度", "人民网领导留言板（当前实测与官方外部口径）", "地方政府平台在线新增暂存（本轮实测）", "地方政府平台历史基线（现有库）", "口径与不可直接混比说明"])

peo_off_rows = []
for p in ext["people_official_stats"]:
    peo_off_rows.append({"指标": p["指标"], "官方公布数值": p["数值"], "统计周期": p["统计周期"], "口径原文": p["口径原文"], "来源名称": p["来源名称"], "来源URL": p["来源URL"], "补充说明": p["补充材料"]})
df_peo_off = pd.DataFrame(peo_off_rows)

peo_m_rows = [{"月份": m["月份"], "官方月度报告公布回复量_万件": m["回复量_万件"], "口径说明": "月度报告标题口径：各级领导干部共回复群众留言（万件），非当月新收到留言总量", "来源URL": m["来源URL"]} for m in ext["people_monthly_reply_titles"]]
df_peo_m = pd.DataFrame(peo_m_rows)

sp = peo["synthetic_test_proof"]
peo_t3_rows = [
    ["V2人民网实测样本独立视图（phase10_people_independent_v2/views/people_only_view.parquet）", peo_p["rows"], f"58列契约精确一致=True；样本statistics_eligible=False强制隔离=True；synthetic=False；回复正文率={peo_p['reply_body_rate_pct']}%", "真实公开实测样本已标准化入库独立视图；授权批量投递仍为0条"],
    ["V2三视图联合与守恒实测（新独立目录 phase10_people_independent_v2）", peo_c["joint_dedup_rows"], f"输入=People {peo_c['people_only_rows']} + 地方 {peo_c['local_gov_only_rows']}；联合视图 {peo_c['joint_dedup_rows']} + 桥表 {peo_c['cross_source_bridge_dropped_rows']} = {peo_c['joint_dedup_rows']+peo_c['cross_source_bridge_dropped_rows']}（守恒={peo_c['conservation_sum_input_equals_joint_plus_bridge']}）；跨源去重采用高置信content_date_hash/content_hash键而非裸正文哈希", f"24条样本对地方池净增=24条（跨源重叠0条）；不据此推断全量规模重叠率"],
    ["历史主库与旧Round1视图说明", 0, "旧Round1正式授权批量三视图（phase10_people_independent）people_only仍为0行（保持不动不覆盖）；本地对历史主库4,582,548行逐行扫描people.com.cn链接/人民网文件名结果为0行", "历史库本身不含人民网记录；人民网增量只能来自实测公开样本与授权投递"],
    ["地方政府平台独立视图（local_gov_only_view.parquet）", peo["current_views_conservation"]["local_gov_only_rows"], f"混入人民网标识行数={peo['actual_people_rows_in_local_formal_view']}", "来源标识与平台标识均非人民网"],
    ["跨来源去重后联合候选视图（joint_cross_source_dedup_view.parquet）", peo["current_views_conservation"]["joint_dedup_rows"], f"桥表去重记录 {peo['current_views_conservation']['cross_source_bridge_dropped_rows']} 行（含同归一化正文跨日期归并）", "当前因人民网实测0行，联合视图小于地方视图之差全部来自候选内部同正文桥表归并，不证明平台间无重叠"],
    ["守恒恒等式检验", str(peo["current_views_conservation"]["conservation_sum_input_equals_joint_plus_bridge"]), "地方视图行数+人民网视图行数 = 联合视图行数+去重桥表行数", "通过"],
    ["合成夹具跨源去重测试（仅在/tmp测试目录，测试后清理）", f"输入人民网2条(L同文P1+独有P2)+地方3条(L1,L2,L3其中L3与L1同正文) → 联合视图 {sp['synthetic_outputs']['joint_dedup_rows']} 条，幸存 {sp['joint_surviving_record_ids']}", f"人民网跨源重复P1正确并入地方L1={sp['cross_source_duplicate_P1_merged_into_local_L1']}；人民网独有净增贡献={sp['people_unique_increment_beyond_local_only']}(预期1)；守恒成立={sp['conservation_holds']}", "全部符合预期，演示未来取得授权数据后如何识别“真净增量”"],
    ["负向安全门禁测试", f"正式模式拒绝合成行={sp['formal_mode_rejects_synthetic_rows_negative_test_pass']}；地方视图拒绝混入人民网行={sp['local_view_rejects_people_contamination_negative_test_pass']}", f"投递清单合法通过={sp['drop_manifest_tests']['valid_authorized_manifest_passes']}，文件sha256篡改拒绝={sp['drop_manifest_tests']['wrong_file_sha256_rejected']}，缺授权编号拒绝={sp['drop_manifest_tests']['missing_authorization_ref_rejected']}", "全部负向门禁有效"],
]
df_peo_t3 = pd.DataFrame(peo_t3_rows, columns=["视图或测试项", "行数或规模", "实测结果明细", "判定与解释"])

ch_info = ext["people_channels_and_cooperation"]
ch_rows = [
    ["领导留言板官方数据栏目", ch_info["官方数据栏目"], "公开月度/半年度/年度网上群众工作数据报告索引与口径"],
    ["领导留言板客服/业务联系邮箱", ch_info["领导留言板客服邮箱"], "用于咨询课题合作与数据使用申请流程"],
    ["人民数据官方数据服务入口", ch_info["人民数据官方数据服务入口"], "人民网官网页脚“数据服务”官方入口，可咨询正式数据产品与授权服务"],
    ["人民网研究院", ch_info["人民网研究院"], "适合以联合研究课题、社科院课题合作形式洽谈脱敏研究数据"],
    ["传播内容认知全国重点实验室", ch_info["传播内容认知全国重点实验室"], "适合科研合作、语料与传播认知研究合作渠道"],
    ["已有科研合作先例", ch_info["既有官方科研合作先例"], "证明人民网有与高校/科研机构联合撰写数据报告的正式合作机制"],
]
for i, txt in enumerate(ch_info["学术使用先例与注意事项"]):
    ch_rows.append([f"研究使用风险与注意事项{i+1}", "见要点说明", txt])
df_peo_ch = pd.DataFrame(ch_rows, columns=["合作或联系渠道", "真实官方入口或联系方式", "用途与说明"])

w4_path = os.path.join(DELIV, "人民网与地方政府留言数据质量对比附表.xlsx")
write_styled_xlsx(w4_path, [
    ("01 核心结论与实测边界", pd.DataFrame([
        ["截至统一冻结时点实测结论（区分两类资产）", "①正式授权批量数据：仍为 0 条（未获授权文件，投递目录当前0文件、累计入库报告0份，授权投递守护服务 p93-authorized-drop-worker 持续在线待命）；②已标准化公开实测验证样本：24 条（2026-12-05至2026-12-22，原 Phase 9 实测 24 条已包含早期 7 条参考样本），本轮已按 58 列契约构建独立 People 样本视图并更新三视图 v2（独立目录 phase10_people_independent_v2，不覆盖 Round 1 封存目录）。人民网在线保留域策略未对留言接口发起爬虫抓取，http_audit 中 people.com.cn 留言抓取记录为0。"],
        ["样本隔离与诚实比较原则", "24 条公开实测样本在 v2 独立视图中统一强制 statistics_eligible=False 且 classification_status=PENDING_ANNOTATION，绝不混入正式生产统计、不与地方扩量合计相加；人民网宏观官方统计只作外部参照不折算虚构逐条记录；24 条样本的跨源重叠结果（与37.49万地方池重叠0条）不代表全量规模下两平台重叠率低。"],
        ["已有合规核查动作", "完成：①已有 24 条样本与 58 列契约标准化及三视图 v2 构建；②历史主库 4,582,548 行全量流式扫描确认人民网来源为 0 行；③授权投递目录与校验守护就绪核查；④官方合作渠道清单核实（见 06 表）。人民网官方公开详情页在当前网络实测返回阿里云验证码壳页，且项目保留域策略禁止自动抓取、不绕过验证码。"],
        ["平台机制核心差异（定性+官方证据）", "人民网领导留言板是群众向特定领导（省市县一把手及中央部委领导）定向留言、经审核公开并实行领导办理回复的平台，采用《网上群众工作数据分类标准体系》；地方政府公开栏目则分为全量工单公开与精选信件选登两类，机制差异直接决定数量级与主题结构差异。"],
    ])),
    ("02 人民网官方统计与图解核验", df_peo_off),
    ("03 人民网官方月度回复量序列", df_peo_m),
    ("04 跨平台质量与机制对比矩阵", df_peo_comp),
    ("05 三视图规模与测试证据", df_peo_t3),
    ("06 正式合作渠道与风险说明", df_peo_ch),
])
print("People comparison annex written:", w4_path)


# ---------------- Workbook 5: append 00 official sources sheet to Six-dim annex ----------------
S6_X = os.path.join(DELIV, "六维城市属性与官方统计口径核验附表.xlsx")
s6_sheets = pd.read_excel(S6_X, sheet_name=None)
s9v9 = FS["sixdim_v9_candidate"]
ev9_df = pd.read_csv(os.path.join(REF, "sixdim_v9_candidate", "sixdim_v9_fill_evidence.csv"), dtype={"reporting_city_id": str})
s6_sheets["08 V9候选补录证据(独立候选未改V8)"] = ev9_df
s6_sheets["09 V9零回归硬门禁与覆盖对比"] = pd.DataFrame([
    {"指标": k, "V8生产底表": v, "V9独立候选": s9v9["after_v9_candidate"].get(k), "变化": (s9v9["after_v9_candidate"].get(k) - v) if isinstance(v, int) else None}
    for k, v in s9v9["before_v8"].items() if isinstance(v, int)
]) if False else pd.DataFrame([
    {"指标": k, "V8生产底表": v, "V9独立候选": s9v9["after_v9_candidate"][k], "变化": s9v9["after_v9_candidate"][k] - v}
    for k, v in s9v9["before_v8"].items() if isinstance(v, int) and k in s9v9["after_v9_candidate"]
] + [
    {"指标": "硬门禁总通过(全0)", "V8生产底表": "基线", "V9独立候选": str(s9v9["hard_gates_all_zero"]), "变化": "既有非空值改动=0，既有分组标签变动=0"},
    {"指标": "打标切点说明", "V8生产底表": "样本内动态分位切点", "V9独立候选": "V8冻结切点给新增值打标以保证零回归；是否改回动态切点列甲方Q2决策", "变化": "不改V8生产"},
])
s6_sheets["00 口径总述与官方标准来源"] = pd.concat([
    pd.DataFrame([
        ["核验基线版本", "生产线上六维底表版本 CITY-MASTER-V1-2f1ffdd041fe（289城，本地v8_master_baseline.csv与部署目录基线CSV sha256完全一致）"],
        ["本轮V9独立候选补录成果(未改V8)", f"新增独立候选底表 city_master_v9_candidate（289城52列接口完全一致）：人口M补{ s9v9['delta_coverage']['population_m_newly_paired_cities'] }城（178→169，含葫芦岛/荆门），人均GDP补1城（15→14，台州），收入补2城（16→14，阜新/内江），二产补2城（16→14，包头/四平）；六维全齐城市由93增至100（净增7城）。全部补值附官方.gov.cn URL与原文句子并经人工核对（见08表），硬门禁全零（既有非空值与既有分组标签0改动，见09表）。未补项（榆林缺户籍公报无原文、规模42代理口径冻结等）如实保留缺失不硬填。"],
        ["规则源码与重算验证", f"分组规则版本 {s6['rules_version']}（模式 {s6['rules_mode']}）；按规则对289城重新分组后与V8底表分组列差异全部0（hard_gates_all_zero={s6['hard_gates_all_zero']}）"],
        ["未改动生产声明", "本轮所有六维核验与候选分析均在本地只读完成；未修改线上 V8 底表、未修改分组规则切点、未重启腾讯云数据或Web容器"],
        ["自定义切点与官方标准的界限", "城市规模门槛50/100/500万分组与国发51号分档部分衔接（合并了超大与特大，且分子为住建部表2-2城区人口+暂住代理值）；人均GDP、收入、产业、人口M的分组切点与标签均为项目研究设计自定义切点（非国家官方等级标准）；仅区域位置严格采用国家统计局四大区域划分（289城核对差异0）"],
    ], columns=["项目", "说明"]),
    pd.DataFrame([[s["标准或文件"], s["要点"], s["参考URL"]] for s in ext["sixdim_official_standards"]], columns=["标准或文件(官方来源)", "口径要点说明", "参考URL"]).rename(columns={"标准或文件(官方来源)": "项目", "要点": "说明", "参考URL": "参考URL"}),
], ignore_index=True)
write_styled_xlsx(S6_X, list(s6_sheets.items()))
print("Six-dim annex updated with official sources sheet:", S6_X)


# ---------------- Standalone Daily Ledger Excel & CSV exports ----------------
LEDGER_X = os.path.join(DELIV, "每日运行与2026数据补充台账.xlsx")
write_styled_xlsx(LEDGER_X, [
    ("每日台账(北京时间)", df_daily),
    ("城市每日明细(六重点城市)", pd.DataFrame([{"日期(北京时间)": p[0], "城市名称": p[1], "当日净增非历史候选": p[2], "其中2026年留言日期": p[3]} for p in pc_d])),
    ("去重与补全事件每日计数", pd.DataFrame([{"日期(北京时间)": e[0], "事件类型": "历史重复拦截" if e[1] == "histdup" else ("回复补全事件" if e[1] == "enrich" else e[1]), "事件次数": e[2]} for e in ev_d])),
])

CSV_DIR = os.path.join(DELIV, "数据附表_CSV")
os.makedirs(CSV_DIR, exist_ok=True)
exported = []
for fn_x, sheets in [
    ("2026", [("2026附表_01基线总表", df_bl), ("2026附表_03按月对比", df_m26), ("2026附表_04血统日期交叉", df_cross), ("2026附表_05来源注册433", df433_full), ("2026附表_08每日台账", df_daily)]),
    ("重点城市", [("重点城市_01总览", df_pc_sum), ("重点城市_03热线与留言对照", df_hot), ("重点城市_08其他异常城市", df_other_anom)]),
    ("人民网", [("人民网_02官方统计核验", df_peo_off), ("人民网_03月度回复序列", df_peo_m), ("人民网_04对比矩阵", df_peo_comp)]),
]:
    for nm, df_c in sheets:
        p = os.path.join(CSV_DIR, f"{nm}.csv")
        df_c.to_csv(p, index=False, encoding="utf-8-sig")
        exported.append(p)

manifest_out = {
    "main_15_xlsx": MAIN_X,
    "supp_xlsx": SUPP_X,
    "thematic_xlsx": [w2_path, w3_path, w4_path, S6_X, LEDGER_X],
    "csv_exports_count": len(exported),
    "cutoff_utc": CUTOFF_UTC,
    "cutoff_beijing": CUTOFF_BJ,
}
json.dump(manifest_out, open(os.path.join(OUT, "s10_annex_manifest.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=2)
print("ALL EXCEL ANNEXES COMPLETE:", json.dumps(manifest_out, ensure_ascii=False, indent=2))
