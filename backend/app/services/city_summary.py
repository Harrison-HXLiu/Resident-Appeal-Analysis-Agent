"""Evidence-bound city narratives. Only the offline command calls a model."""
import hashlib
import json
import re
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import monotonic

from fastapi import HTTPException

VERSION = "city-3"
WRITER = """只输出JSON对象 {"findings":[{"choice":"F1","insight":"通行诉求的增长伴随着建议与投诉并存的表达结构。"}]}。
上例仅示范长度和句式。严格只使用证据已有的分类名称表达判断，严禁引入新概念或事实。insight严格限一句，季度15至25字，年度30至45字，禁止第二句。不要写态度、情绪、感受、心理、阶段、压力、治理、不满、具体咨询内容。不得把占比最高的类别写成全部类别。输入是若干可选证据组合。每段只选一个组合编号。程序将自动把组合中的原句接在你的判断之后，不要复写原句。
季度1—2段，共100—200字；年度2—3段，共200—400字，含自动追加的原句。证据不足可缩短。
各段聚焦不同具体议题，优先解释有意思的变化和性质反差，可选任意维度。明确写议题名。
不要逐句改写统计句；提炼性质和占比结合后能看出的信息。只描述留言，不推断公众动机、原因、现实发生率、治理表现或咨询具体内容。不要写数字、倍数或显著性；
不要出现“高于、低于、更高、更低、更大、幅度、最大”等字样，比较数据由程序插入。
不写标题、榜单、背景、方法、建议、研究展望、核验要求或空话。修订时重写完整JSON。"""
REVIEWER = """复核每个自然段，只允许使用该段 ids 对应的证据。核查议题、时间、参照、分母、
方向和诉求性质。拒绝把咨询细化为政策知晓、申请流程等未知内容，拒绝错配、无依据推论、排名复述、空泛建议、机械核验和重复的发现。
不强求覆盖各维度，不因证据有限而要求扩写。只输出JSON对象 {"pass":true,"issues":[]}，
不通过时 pass 为 false，issues 为具体修改意见字符串数组。"""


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
    limit, maximum = (200, 2) if quarterly else (400, 3)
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
                   target="季度100—200字" if quarterly else "年度200—400字",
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
        if sum(len(p["text"]) for p in sections) + len(text) <= (200 if quarterly else 400):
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
