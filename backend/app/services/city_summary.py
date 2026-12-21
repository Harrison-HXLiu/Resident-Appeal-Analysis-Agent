"""Evidence-bound city narratives. Only the offline command calls a model."""
from decimal import Decimal
import hashlib
import json
import re
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import monotonic

from fastapi import HTTPException

VERSION = "city-4"
WRITER = """你在为社会科学研究人员撰写城市居民政策诉求简报的综合研判。读者已经看过图表。请以城市本期最值得关注的现象为主线，写出一篇可以直接刊入简报的中文短文。

把议题在全市留言中的位置、与参照的差异、历史变化和议题内部的表达方式联系起来。可以把同一领域的多个事项放在一起评价，也可以用另一个领域的反差说明何以需要区分问题反馈、改进意见和信息需求。哪些地方特色值得重视？若只看留言份额会遗漏什么？结合证据给出具体的研究判断，必要时点出公共服务回应方向。由材料决定重点和行文次序，不设内部标题，不逐项报数，不重复讲统计局限或核验步骤。

文风示例（只学表达，不能当作本期数据）：
“从诉求性质来看，两类交通问题呈现出不同的表达特征。道路通行议题中建议与投诉并存，反映出居民既关注现有交通问题，也积极提出改善意见；停车难则以投诉为主，问题反映更加集中。”
“医疗费用诉求主要体现为咨询需求，说明不同热点议题具有不同的诉求性质，不能简单依据留言占比判断问题的严重程度。”
保持这种朴实的写法，开头点明城市和时期，结尾用一两句话收束。不要渲染危机、罗列对策或虚构具体事例。只写议题和诉求性质能支持的评价，不把投诉推测为具体违规或设施短缺，不把咨询细化为报销、政策或手续。全国合并留言不是平均城市。让关键数字支撑观点，避免把每个百分比、倍数和分母全写进来。优先用最有辨识度的一处变化和一组结构反差，引出对本地诉求的整体评价。百分比、年份可以直接写，保留证据的对象、分母和参照名称。只引用原始数值，不能自行相加多个议题的占比，缺少排名时不能称增幅居前；百分点差由未舍入数据计算，不用展示值相减；可选用材料中提供的合计；近似倍数须能由同一对照验证。区分份额变化与条数变化，区分议题内的表达结构与整个议题的份额。可以评价治理议题、提出合理解释，但只对证据涵盖的内容下判断。咨询体现信息需求，不说明具体咨询事项或政策本身的吸引力；投诉和举报体现问题反馈，不能证明问题更严重。避免臆测具体政策、感受或事件。

季度参考250—400字。年度参考500—800字，用充分的篇幅将城市特征、同领域内不同表达的对比及跨领域评价写清楚。用空行区分自然段。证据少可更短，删除重复结论。全文为连贯自然段，以换行分段。仅返回 JSON 对象，summary 为完整正文字符串，evidence_ids 为全文实际使用的证据编号字符串数组。可跨段引用、跨议题比较，正文中不写编号。程序不会另加统计句。修订时返回完整 JSON。"""
REVIEWER = """作为社会科学研究报告审稿人，通读完整 summary，按全文 evidence_ids 核查所引证据。允许不同段落、议题共同支持一个判断。检查数字归属、时间、方向、单位、合计及近似倍数，特别区分全国合并留言和可比城市均值、议题内有效分类和全部已分类留言、占比和绝对量。检查文中的中文数量表述及没有直接写数字的判断。没有全量排名就不能声称排名居前，不能将医疗费用留言直接解释为已证实的居民负担。凡是正文出现证据没有提供的具体问题（如车位不足、违规停车、报销规则）、把全国合并占比称为城市平均、从表达类别推断政策供给短板，都应当退回。不得由咨询推定实际咨询内容、政策吸引力或宣传效果，不得用议题份额推定治理绩效。

评价推论是否有据，允许有分寸的治理评价、跨议题综合、研究问题和明确标识的合理假设。不得仅凭用词、自然段组织或参考篇幅退稿。若把投诉等同于已证实的管理失当、把咨询归于某项未经提供的政策，或由本期构成推断哪类留言推动了历史增量，应指出证据缺口。无需添加通用免责声明。全文只有数据罗列时指出最值得分析的联系。

仅输出 JSON。通过时返回 {"pass":true,"issues":[]}。如有实质错误，返回 {"pass":false,"issues":["引用原句、对应证据及具体修正建议"]}。"""


def evidence(facts, types, pack=None):
    rows = {}

    def add(category, text, source, topic=None):
        rows[f"E{len(rows)+1}"] = dict(category=category, text=text, source=source, topic=topic)

    def reference(name, city, ref, label, source):
        # Only compare displayed shares. Do not derive a new ranking from rounded inputs.
        direction = "高于" if city > ref else "低于"
        comparison = f"{direction}{label}的{ref}%" if city != ref else f"与{label}持平"
        if ref > 0 and city > ref:
            comparison += f"（约为参照的{city/ref:.2f}倍）"
        add("参照", f"{name}在本市占{city}%，{comparison}", source, name)

    total = facts["classified"]
    if not total:
        return rows
    add("样本", f"本期有{total}条已分类留言", "本市已分类留言")
    for topic in facts["l2"][:6]:
        n, name = topic["count"], topic["name"]
        if not n:
            continue
        add("议题", f"{name}有{n}条，占已分类留言的{100*n/total:.2f}%", "02 十大事项")
        counts = types.get(topic["id"], {})
        valid = sum(counts.values())
        if 30 <= valid <= n and valid / n >= .8:
            parts = sorted(counts.items(), key=lambda x: (-x[1], x[0]))[:2]
            shares = "、".join(f"{kind}占{100*count/valid:.2f}%" for kind, count in parts if count)
            if len(parts) == 2 and all(count for _, count in parts):
                shares += f"，两类合计占{100*sum(count for _, count in parts)/valid:.2f}%"
            add("性质", f"{name}的{valid}条有效预测分类中，{shares}",
                f"诉求性质交叉统计 · 有效 {valid}/{n} 条", name)
    if total < 100:
        return rows
    if facts["quarter"]:
        if not pack:
            return rows
        display = pack["part3_features"].get("display") or {}
        label = display.get("label")
        if label and display.get("level") != "structure_observation":
            for item in display.get("items", []):
                a, b = item.get("city_share_pct"), item.get("reference_share_pct")
                if None not in (a, b) and not (item.get("support") or {}).get("low_support"):
                    reference(item["l2_name"], a, b, label, "03 本市特色")
        changes = pack["part5_changes"]
        if changes.get("status") != "AVAILABLE" or changes.get("percentages_suppressed"):
            return rows
        previous, items = changes.get("previous_quarter"), changes["items"]
    else:
        ref = facts.get("reference", {})
        eligible = [t for t in facts["l2"] if ref.get(t["name"]) is not None]
        for t in sorted(eligible, key=lambda t: -abs(t["pct"] - ref[t["name"]]))[:4]:
            reference(t["name"], t["pct"], ref[t["name"]], "同期全国合并留言（含本市）",
                      "03 本市特色 · 按留言量加权")
        previous, items = f"{facts['start']-1}年", facts.get("changes", [])
    for item in items[:4]:
        old, new = item.get("previous_share_pct"), item.get("current_share_pct")
        if previous and None not in (old, new) and old != new:
            delta = item.get("diff_pp")
            note = ""
            if delta and (delta > 0) == (new > old):
                note = f"（{'上升' if delta > 0 else '下降'}{abs(delta)}个百分点）"
            add("变化", f"{item['l2_name']}在样本中的占比从{previous}的{old}%变为本期的{new}%{note}",
                "05 样本占比变化 · 不代表实际发生率", item["l2_name"])
    return rows


NUMBER = re.compile(r"(\d+(?:\.\d+)?)\s*(%|个百分点|倍|年|条|城)?")


def quantities(text):
    """Ignore insignificant zeros and spaces, but preserve units."""
    text = re.sub(r"(?<=\d)\s*\.\s*(?=\d)", ".", text.replace("％", "%"))
    text = re.sub(r"(\d{4})-?Q([1-4])", r"\1年第\2季度", text)
    text = re.sub(r"(?<=\d)\s*个?(?:可比|样本|参照)?城市", "城", text)
    # In coordinated expressions the final unit also applies to the first value.
    text = re.sub(r"(\d+(?:\.\d+)?)(?=\s*(?:和|与|、|及)\s*\d+(?:\.\d+)?\s*(个百分点|倍|条|%))",
                  r"\1\2", text)
    return {format(Decimal(n).normalize(), "f") + unit for n, unit in NUMBER.findall(text)}


def render(draft, rows, period):
    """Check the full narrative against cited facts, never rewrite its prose."""
    if not isinstance(draft, dict):
        raise ValueError("请返回正文和证据数组")
    text, ids = draft.get("summary"), draft.get("evidence_ids")
    if not isinstance(text, str) or not text.strip():
        raise ValueError("summary 不能为空")
    if not isinstance(ids, list) or not ids or not all(isinstance(i, str) and i in rows for i in ids):
        raise ValueError("evidence_ids 只能使用输入中存在的证据编号")
    ids = list(dict.fromkeys(ids))
    allowed = quantities(period)
    for i in ids:
        allowed.update(quantities(rows[i]["text"]))
    extra = quantities(text) - allowed
    if extra:
        raise ValueError("下列数值或单位在所引证据中未找到，请使用原值并核对引用：" + "、".join(sorted(extra)))
    return dict(summary=text.strip(), evidence_ids=ids)


def build(facts, rows, ask):
    if not rows:
        return dict(status="empty", summary="", evidence_ids=[], calls=0)
    quarterly = bool(facts["quarter"])
    candidates = {i: r for i, r in rows.items() if r["category"] in ("参照", "变化", "性质")}
    if not candidates:
        candidates = {i: r for i, r in rows.items() if r["category"] == "议题"}
    # Limit model input by topic, never by a quota per analytical dimension.
    groups = {}
    for i, row in candidates.items():
        groups.setdefault(row["topic"], []).append(i)
    topics = sorted(groups, key=lambda topic: -len(groups[topic]))[:2 if quarterly else 3]
    selected = {i: candidates[i] for topic in topics for i in groups[topic]}
    period = facts["quarter"] or f"{facts['start']}年"
    context = dict(city=facts["scope"][0], period=period)
    payload = dict(**context, target="季度短文，约300字，分段书写" if quarterly else "年度研判，约600字，分段书写，关键判断引用具体占比",
                   evidence={i: r["text"] for i, r in selected.items()})
    calls, issues, draft = 0, [], None
    failures = []
    for _ in range(2 if selected else 0):
        try:
            request = dict(payload)
            if issues:
                request.update(修订要求=issues, 待修订稿=draft, 修订说明="逐条处理审查意见，保留其他可靠分析。")
            calls += 1
            draft = json.loads(ask(WRITER, request, 1500))
            article = render(draft, selected, period)
            cited = {i: selected[i] for i in article["evidence_ids"]}
            calls += 1
            review = json.loads(ask(REVIEWER, dict(**context, **article, evidence=cited), 1000))
            if isinstance(review, dict) and review.get("pass") is True and review.get("issues") == []:
                return dict(status="reviewed", **article, calls=calls, failures=failures)
            issues = (review.get("issues") if isinstance(review, dict) else None) or ["审核格式错误"]
        except ValueError as error:
            issues = [str(error)]
        except HTTPException:
            issues = ["模型服务不可用"]
            failures.append(issues)
            break
        failures.append(issues)
    return dict(status="fallback", calls=calls, failures=failures, summary="", evidence_ids=list(selected))


def cache_path(base, code):
    version = hashlib.sha256((VERSION + WRITER + REVIEWER).encode()).hexdigest()[:16]
    return base.parent / version / f"{code}-{base.stem}.json"


def load(path):
    if path.is_file():
        return json.loads(path.read_text(encoding="utf8"))


def generate(path, facts, rows, ask):
    cached = load(path)
    if cached and cached["evidence"] == rows and cached["status"] != "fallback":
        return cached
    start = monotonic()
    result = build(facts, rows, ask)
    result.update(evidence=rows, elapsed=round(monotonic()-start, 2), version=VERSION)
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile("w", encoding="utf8", dir=path.parent, delete=False) as tmp:
        json.dump(result, tmp, ensure_ascii=False)
    Path(tmp.name).replace(path)
    return result
