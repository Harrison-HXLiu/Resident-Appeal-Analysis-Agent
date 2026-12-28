# -*- coding: utf-8 -*-
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from docx import Document
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml.ns import qn
from docx.shared import Cm, Pt
from openpyxl import Workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")
ACAD_DIR = ROOT / "data_ref" / "academic_open"
OUT_DIR = ROOT / "outputs" / "人民网合作与开放数据拓展"
OUT_DIR.mkdir(parents=True, exist_ok=True)

DOCX_P = OUT_DIR / "人民网2026数据合作清单_供科研合作负责人对接.docx"
XLSX_P = OUT_DIR / "人民网2026数据合作清单与开放来源登记表.xlsx"
JSON_P = OUT_DIR / "人民网合作清单与开放来源登记_机器可读.json"

acad = json.loads((ACAD_DIR / "academic_views_summary_for_reports.json").read_text(encoding="utf-8"))
acad_schema = json.loads((ACAD_DIR / "academic_schema_validation_pandera_frictionless.json").read_text(encoding="utf-8"))
ext = json.loads((ROOT / "data_ref" / "external_sources_verified.json").read_text(encoding="utf-8"))
recov = json.loads((ACAD_DIR / "p10_offline_candidate_recovery_result.json").read_text(encoding="utf-8"))
daily = json.loads((ACAD_DIR / "daily_postdate_stats_latest_20261228.json").read_text(encoding="utf-8"))
ch = ext["people_channels_and_cooperation"]
now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

# Field requirements rows
FIELDS = [
    ("record_key", "记录唯一标识（脱敏）", "必需", "字符串或哈希串", "平台内稳定唯一ID或其不可逆SHA-256；跨批次更新同一条回复时标识不变", "不含用户身份；用于幂等入库与回复更新匹配", "对应 identity_key / external_id"),
    ("post_date", "留言提交时间", "必需", "YYYY-MM-DD（可含时分秒）", "真实留言提交日期；严禁用公开时间、回复时间或导出时间代替", "无个人身份字段", "post_date（严格定年口径）"),
    ("province_code", "省级行政区划代码或名称", "必需", "6位代码或规范省名", "如110000/北京市；省级直辖留言保留省份字段", "到省级不含个人地址", "province"),
    ("city_code", "地级市/直辖市行政区划代码", "必需（尽力提供）", "6位行政区划代码", "优先给GB/T 2260代码；无法归到地级市的省级留言 city 可留空并标“省级留言”，不要强归省会", "到地级市即可，详细街道地址另作脱敏", "reporting_city_id / city"),
    ("district_code_optional", "区县代码（可选）", "可选", "6位代码", "如提供用于区县覆盖研究；项目官方报告按地级市口径使用", "不含门牌号", "不直接改289归属，另存备注"),
    ("title_masked", "留言标题（已脱敏）", "必需", "UTF-8文本", "去除电话、身份证、详细门牌、真实姓名等后交付", "对方交付前完成一次脱敏；我方再做二次扫描", "title_masked"),
    ("body_masked", "留言正文（已脱敏）", "必需", "UTF-8文本", "核心诉求文本；不要工单内部办理流水号堆砌文本", "手机号/身份证/银行卡/住址/姓名均须掩码", "content_masked"),
    ("reply_body_masked", "官方回复正文（已脱敏）", "优先", "UTF-8文本", "已办理回复的正文；未回复可空", "回复中联系电话、经办人手机等须脱敏", "reply_masked"),
    ("reply_date", "回复时间", "优先", "YYYY-MM-DD", "首次公开回复时间（若仅有首次回复时间请注明）", "无个人身份字段", "reply_date / first_reply_date"),
    ("status", "办理/公开状态", "必需", "枚举或原文", "如已回复、未回复、办理中、已办结（保留平台原始值并附代码表）", "无个人身份字段", "has_reply / 原始字段映射"),
    ("platform_category", "平台自带留言类型", "优先", "原文枚举", "如建议、投诉、求助、咨询、举报、表扬等；原样交付不要映射为本项目标签", "无个人身份字段", "ctype_raw / 原始类别"),
    ("platform_domain", "平台自带领域/主题标签", "优先", "原文或编码+字典", "按《网上群众工作数据分类标准体系》原样提供并附字典说明与启用年份", "无个人身份字段", "另存对照字典，统一主题由本课题标注"),
    ("object_level", "留言对象层级/类型", "可选", "原文枚举", "如部委、省级领导、市级领导、县区级领导（或对象类型代码）", "仅需层级或公开职务分类，不需敏感内部信息", "研究对照变量"),
    ("satisfaction_score", "满意度评分三项", "可选", "数值或文本", "解决程度、办理态度、办理速度评分（如平台版本具备）；须注明启用年份（2020年前可能不存在）", "缺失按空值，严禁当0分", "研究敏感性变量"),
    ("data_version", "数据版本与导出批次日期", "必需", "字符串/日期", "用于区分数据版本与真实留言日期，防止把版本发布日当留言发生日", "无个人身份字段", "batch_id / 元数据登记"),
]
EXCLUDED_FIELDS = "明确不需要、也不接收的字段：留言人账号ID/用户ID、昵称/网名、手机号、身份证号、银行卡号、详细家庭住址/门牌号、IP地址或IP属地精确位置、个人主页链接、设备标识等任何可识别或关联到个人的字段。请对方在导出前剔除，不随包传输。"

SCOPE_ROWS = [
    ("数据年份与时间范围（核心）", "核心为 2026-01-01 至最新可交付日期；优先保证 2026下半年（7月至今）、第四季度（10月至今）与12月当月连续完整；若能提供2024—2025年同口径历史对照更佳，但绝不以历史年份冒充2026。每条记录必须带真实 post_date。"),
    ("城市范围", "全国地级市与直辖市全域；优先覆盖现行官方报告289个城市，尤其北京、上海、广州、深圳、杭州、成都、重庆、武汉、南京、西安、天津、沈阳、哈尔滨、合肥及区县公开不足城市。省级领导留言保留省份与留言对象层级，城市代码可空，不强行归入省会城市。"),
    ("更新频率", "首次一次性基线交付（2026-01-01至交接日，建议尽早完成以便进入统一快照）；后续建议按周或按月增量交付（每周一次或每月两次），并附带“回复刷新增量”（对已回复但上次交付未含回复正文的记录按同一 record_key 提供增量更新）。"),
    ("交付格式与校验清单", "推荐 Parquet 或 UTF-8 CSV（避免旧Excel行数上限截断，若用Excel请分表并附各表行数）；每批附 manifest.json/csv 清单：文件名、字节数、SHA-256、行数、字段列表与类型、数据版本、授权/合作编号、导出时间、日期范围、脱敏规则版本。"),
    ("脱敏双门禁要求", "第一门禁（交付方）：按双方确认的脱敏规则在源头剔除身份字段与敏感实体，并附脱敏规则说明与自检残留率；第二门禁（我方入库前）：使用项目生产脱敏与残留扫描复核（手机号、身份证、邮箱、固话、长数字编码等硬身份标识零残留；非合格行直接隔离不入库，绝不放宽规则凑数）。"),
    ("幂等与跨批次对账", "同一 record_key 重复投递不得重复入库；回复更新通过同一 record_key 做桥接更新并保留原始行数审计。每批对账需闭合：原始行数 = 无效日期剔除 + 隐私门禁隔离 + 批内重复去除 + 进入规范视图行数；同时单列与历史库和在线池的重叠数。"),
    ("使用范围与合规约定", "仅用于本课题非商业公共政策研究与统计分析、成果署名按双方约定；不公开传播含可识别信息的原文、不向第三方转售或分发原始包、不建立跨平台个人身份关联。合作期满后按协议约定继续保留或销毁原始包并出具记录。"),
    ("历史存档官方联系补充（三亚CC0文件接口异常）", "北大开放研究数据平台 DOI 10.18170/DVN/XU3Q4W 文件ID 9402 官方下载接口经4次退避重试均返回上游HTTP 500；官方元数据登记的作者联系邮箱为 pkupengxiao@pku.edu.cn（彭晓，北京大学）。建议科研合作负责人正式邮件反馈9402文件接口异常并请求重传或按科研合作方式授权分享历史数据。"),
]

CHANNEL_ROWS = [
    ("领导留言板运营/客服邮箱", ch["领导留言板客服邮箱"], "发送正式课题合作咨询函、字段清单与单位介绍，询问数据合作流程与审批部门（网上群众工作部）"),
    ("人民网服务邮箱", ch["人民网服务邮箱"], "备选总机服务邮箱转接数据合作或内容授权对接"),
    ("人民数据官方数据服务入口", ch["人民数据官方数据服务入口"], "人民网官网页脚“数据服务”入口，咨询正式数据产品、授权数据集或机构采购/合作模式"),
    ("领导留言板官方数据栏目", ch["官方数据栏目"], "官方年度报告、半年度报告、月度数据与客服邮箱发布页（核对外部统计口径用）"),
    ("人民网研究院", ch["人民网研究院"], "适合社科院以联合课题、联合研究报告形式合作，数据用于联合研究分析"),
    ("传播内容认知全国重点实验室", ch["传播内容认知全国重点实验室"], "适合科研实验室合作、文本分析与数据安全联合课题渠道"),
    ("可借鉴的正式高校合作先例", ch["既有官方科研合作先例"], "清华大学数字政府与治理研究院与人民网联合开展“十四五”数据分析报告合作；建议以社科院正式课题公函对接，沿用科研合作范式"),
]

# Build DOCX
doc = Document()
for sec in doc.sections:
    sec.top_margin, sec.bottom_margin = Cm(2.2), Cm(2.2)
    sec.left_margin, sec.right_margin = Cm(2.3), Cm(2.3)
style = doc.styles["Normal"]
style.font.name = "Times New Roman"
style.font.size = Pt(10.5)
style._element.rPr.rFonts.set(qn("w:eastAsia"), "宋体")


def set_run_cn(run, bold=False, size=10.5):
    run.font.name = "Times New Roman"
    run._element.rPr.rFonts.set(qn("w:eastAsia"), "微软雅黑" if bold else "宋体")
    run.font.size = Pt(size)
    run.bold = bold


def h(text, level=1):
    p = doc.add_heading("", level=level)
    r = p.add_run(text)
    set_run_cn(r, bold=True, size=15 if level == 1 else 12)
    return p


def para(text, bold=False):
    p = doc.add_paragraph()
    p.paragraph_format.first_line_indent = Pt(21)
    p.paragraph_format.line_spacing = 1.35
    r = p.add_run(text)
    set_run_cn(r, bold=bold, size=10.5)
    return p


def table(headers, rows, col_widths_cm=None):
    t = doc.add_table(rows=1, cols=len(headers))
    t.style = "Table Grid"
    t.autofit = False
    trPr = t.rows[0]._tr.get_or_add_trPr()
    from docx.oxml import OxmlElement
    tbl_header = OxmlElement("w:tblHeader")
    tbl_header.set(qn("w:val"), "true")
    trPr.append(tbl_header)
    if col_widths_cm:
        for row_obj in t.rows:
            for j, wcm in enumerate(col_widths_cm):
                row_obj.cells[j].width = Cm(wcm)
    for j, htext in enumerate(headers):
        c = t.rows[0].cells[j]
        c.text = ""
        r = c.paragraphs[0].add_run(htext)
        set_run_cn(r, bold=True, size=9)
    for row in rows:
        cells = t.add_row().cells
        if col_widths_cm:
            for j, wcm in enumerate(col_widths_cm):
                cells[j].width = Cm(wcm)
        for j, val in enumerate(row):
            cells[j].text = ""
            r = cells[j].paragraphs[0].add_run(str(val))
            set_run_cn(r, size=8.5)
    doc.add_paragraph()
    return t


p = doc.add_paragraph()
p.alignment = WD_ALIGN_PARAGRAPH.CENTER
r = p.add_run("人民网 2026 年数据合作清单")
set_run_cn(r, bold=True, size=18)
p2 = doc.add_paragraph()
p2.alignment = WD_ALIGN_PARAGRAPH.CENTER
r2 = p2.add_run("（供项目科研合作负责人与人民网正式渠道对接使用）")
set_run_cn(r2, bold=True, size=11)
p3 = doc.add_paragraph()
p3.alignment = WD_ALIGN_PARAGRAPH.CENTER
r3 = p3.add_run(f"编制时间：2026年12月28日（UTC {now_utc}）｜ 密级建议：内部工作材料")
set_run_cn(r3, size=9)

h("一、对接目标与一句话说明（可直接引用给合作方）")
para("我们依托科研机构开展“全国居民政策诉求研究”非商业课题，现已建成官方289个报告城市的居民诉求分析平台与统一脱敏、标签与质量核验流水线。人民网“领导留言板”是国内覆盖部委与省市县三级领导、公开机制规范的权威政民互动平台，希望以正式科研合作方式获得 2026 年（尤其下半年、第四季度与12月）脱敏留言及官方回复数据授权交付，用于城市间诉求结构比较与回应性研究。所有数据仅在课题团队内部按协议使用，交付前后双重脱敏，不接触用户账号与联系方式，不公开传播可识别个人原文。")

h("二、当前基线事实与为什么需要正式授权合作")
para("1. 公开选登栏目存在明确选择性公开与访问边界：北京12345热线2025年官方受理2,580.2万件，但其网站公开互动栏目只展示少量选登信件（该公开选登栏目公开清单226条已按对应时点采全，绝不等于北京全市诉求采全）；上海网站互动受防护与 robots 限制，本库历史有效样本仅5条。人民网领导留言板接口与详情页在当前网络实测返回阿里云验证码防护壳页，本研究严守不破解验证码、不绕过防护、不换IP规避限制的红线。")
para("2. 已核学术开放数据只能作专题补充，不能替代2026下半年人民网全主题数据：Figshare 上 CC BY 4.0 的气候风险专题数据集（底层为人民网领导留言板）干净去重后含 274,101 条独立学术视图记录，但真实留言日期在2026年的只有2,728条且全部在2026年1—2月（H2、Q4、12月均为0），不能按数据集2026年3月更新日冒充2026全年数据；另一份 Mendeley CC BY 4.0 数据集为武汉城市留言板疫情历史语料（截止2021年10月27日），2026年为0。因此人民网2026年下半年全主题数据必须走正式授权合作渠道。")

h("三、对接渠道建议（全部为官方已核实入口）")
table(["合作渠道", "真实入口/邮箱", "对接方式与理由"], CHANNEL_ROWS)

h("四、字段需求清单（最小必要原则：要文本与结构，不要个人身份）")
table(["英文建议字段名", "中文名称", "优先级", "格式", "口径要求与说明", "脱敏要求", "对应项目58列契约"], FIELDS, col_widths_cm=[3.0, 2.2, 1.2, 1.8, 3.6, 2.6, 2.0])
para(EXCLUDED_FIELDS, bold=True)

h("五、年份、城市范围、更新频率与脱敏验收标准")
table(["项目", "具体要求"], SCOPE_ROWS)

h("六、交付后自动验收与闭环对接机制")
para("对方按批次将压缩包与清单文件交付至约定渠道后，我方执行五步自动闭环：第一步，逐字节核验 SHA-256 与清单行数一致、授权/合作编号非空；第二步，剔除昵称、账号等意外混入的列并对文本做生产二次脱敏与硬身份残留扫描，残留不合格行隔离并出具隔离计数；第三步，校验真实 post_date 在有效范围（不晚于核查当日），按官方报告289城市表精确映射，不能确认城市的不强行归属；第四步，按58列标准契约写入人民网独立视图（初始全部保持不具备生产统计资格），并与地方平台独立视图做跨来源正文指纹去重，生成“人民网独立、地方独立、去重联合与桥表”四件套；第五步，经人工抽样复核与课题负责人审批后，按约定决定是否进入联合研究统计，全程保留可回滚备份。人工抽样复核已在运行（对已上线批次的400概率样本+150专项样本材料齐备，当前状态统一标记待人工复核，不虚构模型准确率）。")

doc.save(DOCX_P)

# Build XLSX
wb = Workbook()
thin = Side(style="thin", color="C8D0D8")
border = Border(left=thin, right=thin, top=thin, bottom=thin)
hf = PatternFill("solid", fgColor="1F4E78")
hfont = Font(name="微软雅黑", size=10, bold=True, color="FFFFFF")
bfont = Font(name="微软雅黑", size=10)


def make_sheet(ws, headers, rows, widths):
    for c, htext in enumerate(headers, 1):
        cell = ws.cell(1, c, htext)
        cell.fill, cell.font, cell.border = hf, hfont, border
        cell.alignment = Alignment(wrap_text=True, vertical="center")
        ws.column_dimensions[get_column_letter(c)].width = widths[c - 1]
    for ri, row in enumerate(rows, 2):
        for ci, v in enumerate(row, 1):
            cell = ws.cell(ri, ci, v)
            cell.font, cell.border = bfont, border
            cell.alignment = Alignment(wrap_text=True, vertical="top")
        ws.row_dimensions[ri].height = 48
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = f"A1:{get_column_letter(len(headers))}{len(rows)+1}"


ws1 = wb.active
ws1.title = "合作渠道与一页说明"
make_sheet(ws1, ["合作渠道", "真实入口/邮箱", "对接方式与理由"], CHANNEL_ROWS + [
    ("一页核心口径说明", "见右侧", "核心年份2026（优先H2/Q4/12月）；必需字段含匿名ID、真实留言日期、省市、脱敏标题正文、状态；不要任何用户ID/昵称/电话/身份证/住址/IP；对方一次脱敏+我方二次门禁；批次SHA256清单与幂等对账；仅用于非商业课题研究"),
], [24, 48, 85])

ws2 = wb.create_sheet("字段需求清单")
make_sheet(ws2, ["建议字段名", "中文名称", "优先级", "格式", "口径要求", "脱敏要求", "对应58列契约"], FIELDS, [20, 22, 10, 18, 45, 30, 26])

ws3 = wb.create_sheet("范围频率与脱敏验收")
make_sheet(ws3, ["项目", "具体要求"], SCOPE_ROWS + [("禁收个人身份字段", EXCLUDED_FIELDS)], [26, 120])

fs_d = acad["per_dataset_summary"]["academic_figshare_28120850_v4"]
md_d = acad["per_dataset_summary"]["academic_mendeley_5rzx2gj766_v1"]
ws4 = wb.create_sheet("已核开放数据与候选登记")
reg_rows = [
    ["Figshare Expressions and Responses Dataset v4", "10.6084/m9.figshare.28120850", "人民网领导留言板九类气候灾害专题（非全主题）", "2011-01-01至2026-02-26；2026干净视图2,728条全在1—2月，H2/Q4/12月=0", "CC BY 4.0（DataCite rightsList确认）", "437,023,938字节；sha256 d3fa22b4…；MD5官方一致", "已下载核验并建成58列独立学术视图（干净274,101行；全部statistics_eligible=False）", "描述写280,356实测283,056差2,700已披露；历史池重叠9、在线池重叠0、相对两池新增274,092；Pandera与Frictionless均PASS"],
    ["Mendeley E-GOVERNMENT TEXT MINING DATA IN WUHAN v1", "10.17632/5rzx2gj766.1", "武汉城市留言板（长江网）疫情关键词单城历史语料", f"{md_d['all_post_dates_min']}至{md_d['all_post_dates_max']}；2026=0", "CC BY 4.0（官方data_licence确认）", "zip 4,872,232字节；sha256官方完全一致", "已下载核验并建成58列独立学术视图（干净12,841行；全部statistics_eligible=False）", "主表13,598行、情感分数附表13,559行差39；内部content_date去重757行；历史池/在线池重叠均0、相对两池新增12,841"],
    ["人民网公开网页实测样本", "项目既有实测资产", "人民网领导留言板公开网页样本", "2026-12-05至2026-12-22；24条", "公开网页样本（授权批量仍为0）", "独立三视图v2目录", "58列标准化独立视图24条，statistics_eligible=False", "只验证字段通道与跨源去重，不作代表性推断"],
    ["福建12345热线投诉工单数据（声明2022实为2023）", "10.6084/m9.figshare.32346993.v1", "福建省12345热线结构化工单表（16列无诉求正文、无回复正文）", "摘要写2022年，实测诉求时间2,381,851行全部在2023-01-01至2023-12-31（2022年0行，2026年0）", "CC BY 4.0（DataCite确认）", "官方大小1,309,092,434字节 .dta；MD5 3cdd8596…与官方一致，SHA256 3ab23255…", "已完成下载与MD5双端核验（官方R2 10秒签名URL+标准Range分片断点）；不建留言文本视图，仅建纯聚合汇总", "源表无自由文本诉求正文与回复列，事件地址为准标识符（338格含嵌入11位手机号正则）——不把地址冒充正文；仅输出按月/类别/城市聚合计数且月度/大类/城市加总全部闭合；不并入任何留言统计"],
    ["三亚12345热线官方学术存档", "10.18170/DVN/XU3Q4W", "三亚12345热线2018-10至2019-02工单（论文原文精确为2018-10-02至2019-02-15共137天、184,567条）", "历史存档，2026=0", "CC0（官方元数据 license=CC0 Waiver）", "登记 sanya12345_dataset.csv 90,450,442字节；MD5 a5b20a6c…", "未获取原始CSV（共4次退避重试均上游HTTP 500）；已找到官方联系作者渠道供负责人对接", "官方API接口9402持续GlassFish/nginx 500（网页Cap验证码不破解）；官方元数据datasetContactEmail作者邮箱 pkupengxiao@pku.edu.cn（彭晓，北京大学），建议负责人邮件反馈9402接口异常并请求官方重传或授权分享"],
    ["PPCGR 城市污染关注面板", "10.6084/m9.figshare.31476838.v1", "领导留言板污染主题聚合城市年/月面板（2011—2023）", "2011—2023（无2026逐条）", "DataCite记录CC BY 4.0（API许可字段空）", "3,720行城市年面板+28,665行城市月面板", "不纳入留言视图（聚合面板非逐条留言）", "仅可作宏观对照背景，不进入58列留言独立视图"],
    ["人才政策城市面板（Tacitus Trap）", "10.6084/m9.figshare.32147116.v3", "232城2014—2023聚合城市年面板", "2014—2023", "待核", "2,320城市年观测", "不纳入留言视图（聚合面板）", "非逐条居民留言记录"],
    ["第三方商业转售人民网数据包", "Sohu/CSDN/Juejin等平台售卖帖", "卖家自称2011—2026.10人民网留言，声称2026年17.46万条", "自称到2026年10月（未核验不可信）", "无官方授权链证明", "网盘/CSDN下载交付", "明确不购买、不使用", "授权链不清、含昵称/用户字段且卖家自述漏采约5%；符合课题不采购来路不明数据红线"],
]
make_sheet(ws4, ["数据集/来源", "DOI或标识", "平台与主题范围", "年份覆盖与2026量", "许可核验", "大小与哈希", "当前状态", "对账与限制说明"], reg_rows, [28, 26, 34, 34, 24, 32, 34, 50])

wb.save(XLSX_P)

master_json = {
    "generated_at_utc": now_utc,
    "status": "COOPERATION_CHECKLIST_READY_FOR_PROJECT_LEAD_EXTERNAL_CONTACT_NO_EXTERNAL_CONTACT_MADE_BY_AGENT",
    "official_channels": dict(ch),
    "field_requirements_count": len(FIELDS),
    "excluded_identity_fields_statement": EXCLUDED_FIELDS,
    "academic_views_summary_reference": {
        "local_summary_json": str(ACAD_DIR / "academic_views_summary_for_reports.json"),
        "combined_totals": acad["combined_totals"],
        "schema_validation": {k: {"rows": v["rows"], "pandera_strict_validate_pass": v["pandera_strict_validate_pass"], "frictionless_yearly_csv_valid": v["frictionless_yearly_csv_valid"]} for k, v in acad_schema["datasets"].items()},
    },
    "candidate_recovery_summary": {
        "excel_433_closed_status_breakdown": recov["excel_433_registry_closed_status_breakdown"],
        "reviewed_targets": recov["rejected_and_parser_mismatch_targets_reviewed"],
        "offline_disposition_counts": recov["offline_disposition_counts"],
        "native_register_results": recov["native_register_candidate_results"],
    },
    "daily_postdate_stats_latest": {
        "snapshot_date_bj": daily["snapshot_date_bj"],
        "online_clean_nonhist_2026": {k: daily["online_clean_nonhist_2026_by_post_date"][k] for k in ("y2026_total", "h2_2026_jul_to_today", "q4_2026_oct_to_today", "december_2026_to_today", "distinct_official_289_cities_y2026", "reply_body_nonempty_rate_pct_2026")},
    },
}
JSON_P.write_text(json.dumps(master_json, ensure_ascii=False, indent=2), encoding="utf-8")


def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


print("COOP_DOCX", DOCX_P, DOCX_P.stat().st_size, sha(DOCX_P))
print("COOP_XLSX", XLSX_P, XLSX_P.stat().st_size, sha(XLSX_P))
print("COOP_JSON", JSON_P, JSON_P.stat().st_size, sha(JSON_P))
