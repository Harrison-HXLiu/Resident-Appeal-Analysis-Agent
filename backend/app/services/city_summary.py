"""Evidence-bound city narratives. Only the offline command calls a model."""
import hashlib
import json
import re
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import monotonic

from fastapi import HTTPException

VERSION = "city-3"
WRITER = """你在写供社会科学研究人员阅读的城市简报小结。读者已看过图表。请从全部 choices 中提炼最有解释力的发现，围绕一个中心判断组织全文。用平实、专业的中文写连续自然段，让读者理解单看排名会遗漏什么。

分析时区分议题份额、议题内部的诉求性质，以及这两者各自的时间变化。可以跨议题对读、解释差异、评价值得关注的治理问题，也可提出有依据的研究假设。取舍和结构由材料决定。客观事实、分析判断和待证推测的界线要清楚。判断只走到证据允许的位置，尤其不要用本期构成解释上期以来的增量，也不要从表达类别推断情绪、动机或具体政策原因。

程序负责引用数字、说明参照和呈现比较方向，会将所选组合的统计原句附在段末。insight 只写论证，不写数字、百分号或标题。季度全文参考250—400字，年度参考500—800字，包含附加原句。证据有限时自然收束。避免复述排名、重复背景、空泛建议和机械核验。

只输出如下格式的 JSON。choice 只能是一个原始编号，不可拼接、重复或虚构。行文可跨议题呼应，全文所选编号应覆盖引用的材料。每段可写多句，段数随论证需要而定。修订时返回完整 JSON。

以下仅示范输出格式和推理深度，甲乙不是本期事实。请独立判断，勿照套示例。
{"findings":[{"choice":"F1","insight":"把甲和乙合在一起讨论，容易把共同的议题背景理解成共同的表达方式。乙的留言集中在投诉上，甲却同时存在提出主张和反映问题两条线索。若研究的是居民如何表达意见，仅按这两项在全部留言中所占的份额来排序，就看不到这种分化。"},{"choice":"F2","insight":"甲在留言中所占的份额扩大，给上述差异增加了时间维度。这里能确认的是甲在各类事项中的相对位置发生了变化。至于提出建议的声音是否也随之增多，还取决于此前建议所占的份额和两个时期的留言总量。本期构成相同，背后仍可能有不同的变化路径。"}]}"""
REVIEWER = """你是社会科学研究报告的事实与论证审稿人。将小结作为一篇完整的短文阅读，结合 period、evidence 和正文中的证据引用，判断其核心结论是否成立。允许跨段引用已在全文中绑定的证据，尤其注意不同议题之间的比较是否真正得到双方材料支持。

核对议题、时间、单位、分母、参照范围、权重、变化方向和诉求性质。区分议题在全部留言中的占比与某类表达在该议题内的占比。关注真实数字是否被用于错误对象，或被扩大解释成总体民意、问题发生率、绝对量变化或确定的因果关系。

评价分析时看论证，不按词语裁决。治理、负担、问题突出等评价性语言本身不构成错误。有证据支撑的判断、明确标示为假设的合理解释、具体的研究问题均可接受。若把尚无证据的原因、感受、具体事件或政策效果写成事实，指出原句缺失的证据和可成立的表述边界。

若全文只有统计复述或空泛套话，指出可以从现有证据中提炼的具体关系。不要因未覆盖某个维度、没有固定段落结构、没有建议、篇幅偏短或单纯措辞偏好退稿。不要要求作者补造数据或追加通用免责声明。

只输出 JSON 对象。通过时返回 {"pass":true,"issues":[]}。存在实质问题时返回 {"pass":false,"issues":["具体问题及可执行的修订意见"]}。每条意见说明哪项判断与哪条证据不符，或论证缺少了什么联系。只要求修正必要部分。"""


def evidence(facts, types, pack=None):
    rows = {}

    def add(category, text, source, topic=None, short=None):
        rows[f"E{len(rows)+1}"] = dict(category=category, text=text, source=source, topic=topic,
                                       short=short or text)

    def reference(name, city, ref, label, source):
        # Only compare displayed shares. Do not derive a new ranking from rounded inputs.
        direction = "高于" if city > ref else "低于"
        comparison = f"{direction}{label}的{ref}%" if city != ref else f"与{label}持平"
        brief_label = label.split("（")[0]
        short = f"{name}占{city}%，{direction}{brief_label}的{ref}%" if city != ref else None
        add("参照", f"{name}在本市占{city}%，{comparison}", source, name, short)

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
            add("性质", f"{name}的{valid}条有效预测分类中，{shares}",
                f"诉求性质交叉统计 · 有效 {valid}/{n} 条", name, f"{name}的有效分类中，{shares}")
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
            verb = "升至" if new > old else "降至"
            when = "上季" if facts["quarter"] else "上年"
            add("变化", f"{item['l2_name']}在样本中的占比从{previous}的{old}%变为本期的{new}%",
                "05 样本占比变化 · 不代表实际发生率", item["l2_name"],
                f"{item['l2_name']}占比从{when}的{old}%{verb}{new}%")
    return rows


def render(draft, rows, quarterly=True):
    parts = draft.get("findings") if isinstance(draft, dict) else None
    limit, maximum = (400, 2) if quarterly else (800, 3)
    if not isinstance(parts, list) or not 1 <= len(parts) <= maximum:
        raise ValueError(f"保留一至{maximum}项发现")
    sections, used = [], set()
    for part in parts:
        if not isinstance(part, dict):
            raise ValueError("发现格式错误")
        ids, insight = part.get("ids"), part.get("insight")
        if not isinstance(ids, list) or not 1 <= len(ids) <= 2 or not all(isinstance(i, str) and i in rows for i in ids):
            raise ValueError("每段必须引用一至两条有效证据")
        topics = {rows[i]["topic"] for i in ids}
        if len(topics) > 1 or topics.intersection(rows[i]["topic"] for i in used):
            raise ValueError("每段只分析一个事项，同一事项仅写一次")
        if used.intersection(ids) or len(set(ids)) != len(ids):
            raise ValueError("证据不可重复")
        if not isinstance(insight, str) or not insight.strip() or re.search(
                r"[\d{}%％#*\n]|显著|倍|个体化|政策引导性|差距更|更大|更小|最大|最小|更高|更低|幅度|更突出|更为突出|偏离|高出|低于|高于", insight):
            raise ValueError("只写定性分析，不写数字、标题、显著性或差距大小")
        if re.search(r"管理缺位|治理|负面|负担|压力|情绪|心理|困扰感|对抗性|不满|认知|动机|流程|阶段|态度|共同构成|政策知晓|申请流程|后续|核验|进一步研究|建议加强|核心发现|研究关注|重点议题与结构特征", insight):
            raise ValueError("禁止推断具体内容、感受、治理状况；只描述分类之间的联系，去掉标题和建议")
        used.update(ids)
        lead = insight.strip().rstrip("。；，：")
        text = lead + "。" + "；".join(rows[i]["short"] for i in ids) + "。"
        sections.append(dict(text=text, ids=ids))
    size = sum(len(s["text"]) for s in sections)
    if size > limit:
        raise ValueError(f"含自动插入的证据共{size}字，限{limit}字，请精简或减少发现")
    return sections


def build(facts, rows, ask):
    if not rows:
        return dict(status="empty", sections=[], calls=0)
    quarterly = bool(facts["quarter"])
    candidates = {i: r for i, r in rows.items() if r["category"] in ("参照", "变化", "性质")}
    if not candidates:
        candidates = {i: r for i, r in rows.items() if r["category"] == "议题"}
    # Limit model input by topic, never by a quota per analytical dimension.
    groups = {}
    for i, row in candidates.items():
        groups.setdefault(row["topic"], []).append(i)
    topics = sorted(groups, key=lambda topic: -len(groups[topic]))[:2 if quarterly else 3]
    # Expose one concise bundle per issue so facts cannot leak between alternative bundles.
    choices = {}
    for topic in topics:
        ids = groups[topic]
        if len(ids) > 2:
            # Keep the leading change shown in 05 and prefer 03 for other issues.
            changes = [i for i, r in candidates.items() if r["category"] == "变化" and r["topic"] in topics]
            omit = "参照" if changes and changes[0] in ids else "变化"
            ids = [i for i in ids if rows[i]["category"] != omit]
        choices[f"F{len(choices)+1}"] = ids
    payload = dict(period=facts["quarter"] or f"{facts['start']}年",
                   target="季度250—400字" if quarterly else "年度500—800字",
                   choices={k: [rows[i]["short"] for i in ids] for k, ids in choices.items()})
    calls = 0
    issues = []
    draft = None
    for _ in range(2 if candidates else 0):
        try:
            calls += 1
            request = {**payload, "修订要求": issues}
            if issues and draft:
                request["待修订稿"] = draft
            draft = json.loads(ask(WRITER, request, 1500))
            parts = draft.get("findings") if isinstance(draft, dict) else None
            if not isinstance(parts, list) or not all(isinstance(p, dict) and
                    isinstance(p.get("choice"), str) and p["choice"] in choices for p in parts):
                raise ValueError("每项发现必须选择一个有效的 choice 编号")
            bound = [dict(ids=choices[p["choice"]], insight=p.get("insight")) for p in parts]
            sections = render({"findings": bound}, candidates, quarterly)
            calls += 1
            cited = {i: rows[i] for section in sections for i in section["ids"]}
            review = json.loads(ask(REVIEWER, {"period": payload["period"], "evidence": cited, "正文": sections}, 1000))
            if isinstance(review, dict) and review.get("pass") is True and review.get("issues") == []:
                return dict(status="reviewed", sections=sections, calls=calls)
            issues = review.get("issues") if isinstance(review, dict) else ["请重新生成"]
        except ValueError as error:
            issues = [str(error)]
        except HTTPException:
            issues = ["模型服务不可用"]
            break
    sections = []
    for ids in choices.values():
        text = "；".join(rows[i]["short"] for i in ids) + "。"
        if sum(len(p["text"]) for p in sections) + len(text) <= (400 if quarterly else 800):
            sections.append(dict(text=text, ids=ids))
    if not sections:
        key = next(iter(rows))
        sections.append(dict(text=rows[key]["short"]+"。", ids=[key]))
    return dict(status="fallback", calls=calls, issues=issues, sections=sections)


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
