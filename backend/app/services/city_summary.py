"""Evidence-bound city narratives. Only the offline command calls a model."""
import hashlib
import json
import re
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import monotonic

from fastapi import HTTPException

VERSION = "city-2.1"
TITLES = {"core": "核心发现", "topics": "重点议题与结构特征", "changes": "变化趋势与研究关注"}
WRITER = """为社会科学研究人员写城市简报。只输出JSON。每段由证据编号数组 ids 和定性分析 insight 构成。
程序先把 ids 对应的原句自动排成一段，再接上你写的 insight。insight 中严禁出现数字、百分号、编号、年份、
重复证据原句、数量词或排名。你只负责写数字之外的分析信息。以下为结构示例，内容必须按输入替换：
{"core":{"ids":["E2","E4"],"insight":"两类事项在样本中的份额接近，但居民表达的需求有何不同，值得从诉求性质进一步辨别。"},
"topics":{"ids":["E3","E5"],"insight":"交通议题侧重改进建议，报销议题更多指向咨询。若仅按留言量排序，容易忽略两者在研究问题上的差异。"},
"changes":{"ids":["E16"],"insight":"该事项的样本份额有所回落。后续可核验其留言数量是否也同步下降，以区分分母变化与事项本身的变动。"}}
严格按证据的 section 分配段落，不得跨段引用。有参照时 core 必须选参照，分析本市与参照的相对侧重；
topics 选存在反差的诉求性质，讨论只看排名会混淆哪些不同需求；changes 限样本变化及具体待核验问题。
每段只讨论该段证据支持的内容。严禁写“显著”“排名靠前”“数量相近”等未经验证的措辞。
不要用同义词复述已列数据。重点解释读者容易误读什么、现有统计能区分什么、下一步核对什么能回答具体问题。
每段只能引用一至两条最相关的证据，超过两条将被拒绝，勿穷举，编号跨段不重复。无变化证据省略 changes，材料稀少只写 core。
季度约400字，年度约800字，分析优先，宁短勿重复。只依据所给聚合数据，限定参照范围。
不要写倍数。core 禁止比较不同议题之间的差距大小或排序。只讨论参照方式对解读的影响，和后续要核验的研究问题。不得赋予事项额外属性（如个体化、政策引导、设施配置等），不要推断需要何种回应。不得把投诉解读成纠纷、冲突，不推测建议的具体内容，不推测动机。不得推断居民总体、真实采集完整性、治理表现、因果或统计显著性，不编造案例或政策。修订时重写完整JSON。"""
REVIEWER = """独立审查城市简报。只依据提供的聚合证据，检查渲染正文的议题、数字、时间、单位、参照范围、
变化方向及性质分母是否一致。拒绝无依据的判断、因果、代表性、绩效推断、遗漏关键限定或单纯罗列。
投诉不等于纠纷或冲突，建议不等于特定规划或政策诉求，不可推断未提供的细节。每段仅使用该段ids核查。允许短文，允许提出明确待核验的问题。只输出JSON，格式
{"pass":true,"issues":[]}，不通过时 pass 为 false，issues 为具体修订意见字符串数组。"""


def evidence(facts, types, pack=None):
    rows = {}

    def add(category, text, source, topic=None):
        rows[f"E{len(rows)+1}"] = dict(category=category, text=text, source=source, topic=topic)

    def reference(name, city, ref, label, source):
        # Only compare displayed shares. Do not derive a new ranking from rounded inputs.
        direction = "高于" if city > ref else "低于"
        comparison = f"{direction}{label}的{ref}%" if city != ref else f"与{label}持平"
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
            add("变化", f"{item['l2_name']}在样本中的占比从{previous}的{old}%变为本期的{new}%",
                "05 样本占比变化 · 不代表实际发生率", item["l2_name"])
    return rows


def render(draft, rows):
    if not isinstance(draft, dict) or "core" not in draft or set(draft) - TITLES.keys():
        raise ValueError("章节格式错误")
    sections, used = [], set()
    for key, title in TITLES.items():
        if key not in draft:
            continue
        part = draft[key]
        if not isinstance(part, dict):
            raise ValueError("段落格式错误")
        ids, insight = part.get("ids"), part.get("insight")
        if not isinstance(ids, list) or not 1 <= len(ids) <= 2 or not all(isinstance(i, str) and i in rows for i in ids):
            raise ValueError("每段必须引用一至两条有效证据，不能超过两条")
        if any(rows[i].get("section", key) != key for i in ids):
            raise ValueError("编号只能用于其 section 指定的段落")
        if used.intersection(ids) or len(set(ids)) != len(ids):
            raise ValueError("证据不可重复")
        if not isinstance(insight, str) or not insight.strip() or re.search(r"[\d{}%％]|显著|倍|个体化|政策引导性", insight):
            raise ValueError("insight中禁止出现数字、倍数、推测性属性、证据编号或显著性判断，只写定性分析")
        if key == "core" and re.search(r"差距|更大|更小|最大|最小|更高|更低|幅度|更突出|更为突出|偏离|高出|低于|高于", insight):
            raise ValueError("核心段的方向由程序写入，禁止自行比较差距、幅度及高低，只讨论样本范围与具体研究问题")
        if key == "changes" and not any(rows[i]["category"] == "变化" for i in ids):
            raise ValueError("变化段缺少变化依据")
        used.update(ids)
        text = "；".join(rows[i]["text"] for i in ids) + "。" + insight.strip()
        sections.append(dict(title=title, text=text, ids=ids))
    return sections


def build(facts, rows, ask):
    if not rows:
        return dict(status="empty", sections=[], calls=0)
    has_ref = any(row["category"] == "参照" for row in rows.values())
    candidates = {}
    # Prefer the same issues across sections, retaining the order shown on the page.
    featured = [r["topic"] for r in rows.values() if r["category"] == "参照"][:2]
    ordered = sorted(rows.items(), key=lambda pair: pair[1]["topic"] not in featured)
    for i, row in ordered:
        category = row["category"]
        if has_ref and category in ("样本", "议题"):
            continue
        section = {"性质": "topics", "变化": "changes"}.get(category, "core")
        if sum(r["section"] == section for r in candidates.values()) < 2:
            candidates[i] = dict(row, section=section)
    payload = dict(city=facts["scope"][0], period=facts["quarter"] or f"{facts['start']}年",
                   coverage=facts["periods"], evidence=candidates)
    calls = 0
    issues = []
    for _ in range(2):
        try:
            calls += 1
            draft = json.loads(ask(WRITER, {**payload, "修订要求": issues}, 2600))
            sections = render(draft, candidates)
            calls += 1
            review = json.loads(ask(REVIEWER, {**payload, "正文": sections}, 1000))
            if isinstance(review, dict) and review.get("pass") is True and review.get("issues") == []:
                return dict(status="reviewed", sections=sections, calls=calls)
            issues = review.get("issues") if isinstance(review, dict) else ["请重新生成"]
        except ValueError as error:
            issues = [str(error)]
        except HTTPException:
            issues = ["模型服务不可用"]
            break
    ids = list(rows)[:2]
    return dict(status="fallback", calls=calls, issues=issues,
                sections=[dict(title="样本概况", text="。".join(rows[i]["text"] for i in ids)+"。", ids=ids)])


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
