"""Reusable pure-Python/numpy helpers for RADS Phase 9.0 semantic issue evidence.

No external API calls, no model training, CPU only. Resident text never leaves the
runtime except for explicitly controlled, PII-scanned short excerpts stored only in
*_CONTROLLED_*.json files.
"""

from __future__ import annotations

import math
import re
import unicodedata
from collections import Counter, defaultdict
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

# ---------------------------------------------------------------------------
# PII patterns and text cleaning (NFKC first so full-width digits are caught)
# ---------------------------------------------------------------------------

PII_PATTERNS: Dict[str, re.Pattern[str]] = {
    "mobile": re.compile(r"(?<![\d.])1[3-9](?:[-\s]?\d){9}(?!\d)"),
    "landline": re.compile(r"(?<![\d.])0\d{2,3}[-\s]?\d{7,8}(?!\d)"),
    "id_card": re.compile(r"(?<![\d.])(?:\d{17}[\dXx]|\d{15})(?!\d)"),
    "bank_card": re.compile(r"(?<![\d.])(?:\d{16,19}|(?:\d{4}[-\s]){3}\d{4})(?!\d)"),
    "email": re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"),
}

# Redaction order: email, mobile, landline, ID, bank card before generic long digits.
_PII_REDACT_ORDER = ("email", "mobile", "landline", "id_card", "bank_card")

HTML_TAG_RE = re.compile(r"<[^>]{0,300}>")
URL_RE = re.compile(r"(?:https?://|www\.)[^\s<>\"']+", re.IGNORECASE)
LONG_DIGITS_RE = re.compile(r"\d{6,}")
ELLIPSIS_RE = re.compile(r"(?:\.{3,}|…+)")
NAME_LABEL_RE = re.compile(r"(姓名[:：])\s*[\u4e00-\u9fff]{2,4}")
WO_JIAO_RE = re.compile(r"(我叫)[\u4e00-\u9fff]{2,3}(?=[，,。；;\s])")
ID_LABEL_RE = re.compile(r"((?:身份证|身份证号)[:：]?)\s*[\dXx\s-]{10,30}")
ROOM_NUM_RE = re.compile(r"\d+(?:单元|室|号房)")
STAR_RUN_RE = re.compile(r"\*+")
WS_RE = re.compile(r"\s+")
REPEAT_PUNCT_RE = re.compile(r"([，。；！？、])\1+")

STRONG_PUNCT = "，。；！？\n"
TRIM_EDGE_CHARS = " \t\r\n，。、；！？:："


def scan_pii(text: str) -> Dict[str, int]:
    """Return strict residual PII hit counts by type (5 categories only, NFKC-aware)."""
    if not text:
        return {k: 0 for k in PII_PATTERNS}
    s = unicodedata.normalize("NFKC", str(text))
    return {k: len(pat.findall(s)) for k, pat in PII_PATTERNS.items()}


def pii_total_hits(scan_result: Mapping[str, int]) -> int:
    return int(sum(int(v) for v in scan_result.values()))


def clean_text(raw_text: Any) -> str:
    """NFKC normalize, strip HTML/URLs/ellipsis, redact PII and long digits."""
    if raw_text is None:
        return ""
    s = unicodedata.normalize("NFKC", str(raw_text))
    if not s:
        return ""
    s = HTML_TAG_RE.sub(" ", s)
    s = URL_RE.sub(" ", s)
    s = ID_LABEL_RE.sub(" ", s)
    for key in _PII_REDACT_ORDER:
        s = PII_PATTERNS[key].sub(" ", s)
    s = NAME_LABEL_RE.sub(r"\1 ", s)
    s = WO_JIAO_RE.sub(r"\1 ", s)
    s = ROOM_NUM_RE.sub("，", s)
    s = LONG_DIGITS_RE.sub(" ", s)
    s = ELLIPSIS_RE.sub("，", s)
    s = STAR_RUN_RE.sub("，", s)
    s = WS_RE.sub(" ", s).strip()
    s = REPEAT_PUNCT_RE.sub(r"\1", s)
    return s.strip(" ，、;；")


# ---------------------------------------------------------------------------
# PII canary tests (synthetic non-real examples, positive and negative)
# ---------------------------------------------------------------------------

POSITIVE_PII_CANARIES: Tuple[Tuple[str, str], ...] = (
    ("mobile_plain", "请联系13812345678协商电梯维修"),
    ("mobile_separated", "联系电话138-1234-5678请回电"),
    ("mobile_fullwidth", "电话１３８１２３４５６７８请联系"),
    ("landline_dash", "座机0571-87654321工作时间可联系"),
    ("landline_plain", "固定电话01087654321已停机"),
    ("id_18", "身份证号330102199001011234用于核对"),
    ("id_18_x", "身份证33010219900101123X尾号校验"),
    ("bank_16", "银行卡号6222021234567890请退费"),
    ("bank_19", "卡号6222021234567890123待核验"),
    ("email_std", "邮箱test.user@example.com请回复"),
)

NEGATIVE_PII_CANARIES: Tuple[Tuple[str, str], ...] = (
    ("date_and_room_numbers", "小区3栋2单元2024年电梯故障维修不及时"),
    ("year_and_fee", "2025年物业费每月2.5元每平方米存在争议"),
    ("short_policy_numbers", "依据2023年第15号文件第12条规定申请补贴"),
    ("already_masked_text", "联系电话已脱敏，电梯维修基金使用公示不透明"),
    ("ordinals_and_area", "楼栋共18层，电梯额定载重800公斤运行异响"),
)


def run_pii_canary_tests() -> Dict[str, Any]:
    cases: List[Dict[str, Any]] = []
    for name, text in POSITIVE_PII_CANARIES:
        raw_scan = scan_pii(text)
        cleaned = clean_text(text)
        clean_scan = scan_pii(cleaned)
        raw_detected = pii_total_hits(raw_scan) > 0
        redacted_clean = pii_total_hits(clean_scan) == 0
        cases.append({
            "name": name,
            "polarity": "positive_redaction",
            "raw_hits_by_type": raw_scan,
            "raw_detected": raw_detected,
            "after_clean_hits_by_type": clean_scan,
            "after_clean_zero_hits": redacted_clean,
            "pass": bool(raw_detected and redacted_clean),
        })
    for name, text in NEGATIVE_PII_CANARIES:
        raw_scan = scan_pii(text)
        cleaned = clean_text(text)
        clean_scan = scan_pii(cleaned)
        ok = pii_total_hits(raw_scan) == 0 and pii_total_hits(clean_scan) == 0
        cases.append({
            "name": name,
            "polarity": "negative",
            "raw_hits_by_type": raw_scan,
            "after_clean_hits_by_type": clean_scan,
            "pass": bool(ok),
        })
    # Category-specific assertions (prove each scanner type actually fires).
    category_hits = {}
    for name, text in POSITIVE_PII_CANARIES:
        for k, v in scan_pii(text).items():
            category_hits[k] = category_hits.get(k, 0) + v
    expected_categories = set(PII_PATTERNS.keys())
    per_category_detected = {
        k: bool(category_hits.get(k, 0) > 0) for k in sorted(expected_categories)
    }
    all_pass = all(c["pass"] for c in cases) and all(per_category_detected.values())
    return {
        "pass": bool(all_pass),
        "cases": cases,
        "per_category_detected": per_category_detected,
        "n_positive": len(POSITIVE_PII_CANARIES),
        "n_negative": len(NEGATIVE_PII_CANARIES),
    }


# ---------------------------------------------------------------------------
# Boundary-aware extractive phrase candidates + C-value + c-TF-IDF / lift
# ---------------------------------------------------------------------------

# Prompt-specified grammatical boundary characters.
BOUNDARY_CHARS = frozenset("的了和与及或在是我也就都还也又并请望希可应能为于到把被让给很更最")
BOUNDARY_RE = re.compile("[" + "".join(sorted(BOUNDARY_CHARS)) + "]+")
CHINESE_RUN_RE = re.compile(r"[\u4e00-\u9fff]+")

# Exact prompt particle boundaries (cannot start or end a phrase).
PROMPT_EDGE_PARTICLES = frozenset("的了和与在是对及等或")
START_FORBIDDEN = PROMPT_EDGE_PARTICLES | frozenset(
    "也很更最就又都还并或而于把被让给向从请应望希到我你们他但万以为该每"
)
END_FORBIDDEN = PROMPT_EDGE_PARTICLES | frozenset(
    "而并也很更最就又都还于把被让给向从之其不没请们我你候得能要可会里映问决一变为内旗县"
)
TRUE_PARTICLES = frozenset("的了和与在是对及等了着过吧呢吗")
# Internal particles / pronoun-interrogative-modal sequences produce clauses, not noun phrases.
FORBIDDEN_INTERNAL_RE = re.compile(
    r"[的了着过是]|什么|怎么|为什么|如何|认为|只能|可以|到现在|没有|还没|我们|你们|他们"
    r"|给我|给你|给他|给她"
)
BAD_START_PREFIXES = (
    "本人", "我家", "我们", "你们", "大家", "特此", "现向", "关于", "对于", "针对", "反映", "要求", "中华",
    "这种", "一个", "一名",
)
# Pure temporal filler shapes (exact shape of generic time expressions only).
TIME_ONLY_RE = re.compile(
    r"^(?:第?[一二三四五六七八九十两0-9]+(?:天|日|个月|月|年|号)|[这那](?:个|一)?(?:天|日|月|年|次)|"
    r"每天|每月|每年|天天|月月|年年|月底|年底|月初|年初|一个月|两个月|三个月|"
    r"[一二两三四五六七八九十半几]+(?:个)?(?:多)?(?:小时|分钟|个月|月|年|天))$"
)
# Pure communication-channel / mailbox boilerplate substrings (not issue topics).
META_SUBSTRING_RE = re.compile(
    r"来电|来信|写信|信箱|诉求人|联系方式|联系电话|电话回复|您好|此显示|热线号码|写信人"
    r"|来话人|信件内容|诉求来源|诉求内容|诉求标题|诉求类型|联系核实|共和国"
)
AGENCY_FULL_SUFFIX_RE = re.compile(
    r"(?:人力资源和社会保障局|医疗保障局|住房和城乡建设局|市场监督管理局|自然资源和规划局|社会保障局|公安局)$"
)
SHI_PREFIX_EXCEPT_RE = re.compile(r"^市(?!民|政|场)")

# Exact-match generic filler blocklist ONLY. Longer phrases containing 问题/管理 are NEVER
# blocked merely for containing them.
GENERIC_BLOCKLIST = frozenset({
    "相关问题", "管理部门", "相关部门", "政府部门", "处理情况", "意见建议",
    "事项", "情况", "问题", "处理", "管理", "领导", "希望解决", "有关部门",
    "主管单位", "主管部门", "有关单位", "相关单位", "责任单位", "职能部门",
    "政府机关", "人民群众", "广大市民", "小区业主", "物业公司", "工作人员",
    "反映问题", "投诉举报", "咨询建议", "其他问题", "投诉问题", "相关事项",
    "相关信息", "具体情况", "有关情况", "相关企业", "有关单位",
    "要求解决", "请求解决", "恳请解决", "尽快解决", "予以解决", "给予解决",
    "得到解决", "希望解决", "解决问题", "处理问题", "进行处理", "妥善处理",
    "认真处理", "尽快处理", "调查处理", "核实处理", "予以处理", "给予处理",
    "调查核实", "核实情况", "了解情况", "领导重视", "领导批示", "感谢领导",
    "人民政府", "特此反映", "特此投诉", "现反映", "本人反映", "进行反映",
    "加强管理", "加强监管", "规范管理", "依法处理", "严肃处理", "公平公正",
    "维权", "投诉", "举报", "咨询", "建议", "求助",
    # Exact-match non-issue fillers: company suffixes, bare actors, time expressions.
    "有限公司", "有限责任公司", "科技有限公司", "股份有限公司", "集团公司",
    "公交公司", "开发公司", "建筑公司", "施工单位", "老年人", "农民工",
    "小学生", "中学生", "大学生", "残疾人", "公交车", "第二天", "第一天",
    "第三天", "什么时候", "到现在", "每个月", "每年都", "上半年", "下半年",
    "今年以来", "前段时间", "直到现在", "时至今日", "路公交车",
    "开发商", "老百姓", "出借人", "借款人", "信件内容不在此显示",
    "人力资源和社会保障局", "住房和城乡建设局",
    # Exact-match residuals, form/agency labels and generic category labels (len-3 closed or
    # handled with boundary chain completion).
    "限公司", "关部门", "关单位", "门核实", "业公司", "有限公", "有问题", "有没有",
    "有时候", "物业服务", "小区物业", "物业管理", "公共交通", "住建局", "教育局",
    "公安局", "财政局", "民政局", "人社局", "医保局", "金融办", "城管局", "街道办",
    "承办单位", "部门核实", "相关部门核实", "部门立即", "来话人", "来电人", "投诉人",
    "举报人", "申请人", "当事人", "个小时", "情况下", "不知道", "想问一下",
    "咨询一下", "不了解", "网上投诉", "杭州市", "不解决问题", "处理结果",
    "理结果", "反馈完整", "村村民", "诉求标题", "诉求类型", "反映情况",
    "不合理", "不方便", "派出所", "镇政府", "存在很大", "存在严重", "事情发生",
    "越来越", "这个事", "这件事", "怎么办", "外开放", "能供暖", "这几天", "这些天",
    "一个人",
})

# Meanings only used for QA documentation of exact-match scope.
BLOCKLIST_POLICY_NOTE = "仅精确匹配停用词表，绝不因包含问题或管理而拦截长短语"


def is_valid_phrase_shape(cand: str, min_len: int = 3, max_len: int = 12) -> bool:
    if not cand or not (min_len <= len(cand) <= max_len):
        return False
    if any(ord(ch) < 0x4E00 or ord(ch) > 0x9FFF for ch in cand):
        return False
    if cand[0] in START_FORBIDDEN or cand[-1] in END_FORBIDDEN:
        return False
    if cand[0] == cand[1] and cand[0] not in "天人每家年月日村市区老":
        return False
    if FORBIDDEN_INTERNAL_RE.search(cand) or META_SUBSTRING_RE.search(cand):
        return False
    if cand.startswith(BAD_START_PREFIXES) or cand.endswith("公司"):
        return False
    if cand.endswith("金融办"):
        return False
    if SHI_PREFIX_EXCEPT_RE.match(cand):
        return False
    if re.fullmatch(r"[\u4e00-\u9fff]{2,3}市", cand) or AGENCY_FULL_SUFFIX_RE.search(cand):
        return False
    if cand in GENERIC_BLOCKLIST or TIME_ONLY_RE.match(cand):
        return False
    return True


def candidate_strings_for_text(text: str, min_len: int = 3, max_len: int = 12) -> set[str]:
    """Boundary-aware contiguous substrings (pure Chinese, deduplicated per doc).

    Any candidate c passing is_valid_phrase_shape satisfies:
        c in candidate_strings_for_text(t)  iff  (c in t and is_valid_phrase_shape(c))
    for Chinese-only candidate strings c of length min_len..max_len, because light
    segments are full Chinese runs. This guarantees exact substring-count agreement.
    """
    out: set[str] = set()
    for run in CHINESE_RUN_RE.findall(text):
        segments = [run]
        if BOUNDARY_RE.search(run):
            segments.extend(BOUNDARY_RE.split(run))
        for seg in segments:
            L = len(seg)
            if L < min_len:
                continue
            hi = min(max_len, L)
            for l in range(min_len, hi + 1):
                for i in range(0, L - l + 1):
                    c = seg[i:i + l]
                    if is_valid_phrase_shape(c, min_len, max_len):
                        out.add(c)
    return out


def _is_lexical_ext_char(ch: str) -> bool:
    if not ch or len(ch) != 1:
        return False
    o = ord(ch)
    if o < 0x4E00 or o > 0x9FFF:
        return False
    # Only true grammatical particles and pronouns are non-lexical for extension;
    # lexical components like 就(就医) or 有(有限公司) remain extendable.
    if ch in TRUE_PARTICLES or ch in "我你他她们吧呢吗":
        return False
    return True


def filter_canonical_phrase_pool(
    cluster_texts: Sequence[str],
    df_counter: Mapping[str, int],
    eligible: Sequence[str],
    min_len: int = 3,
    max_len: int = 12,
    ext_share_thresh: float = 0.40,
) -> set[str]:
    """Suppress subword-truncation fragments via dominant neighbor extension chains.

    If >=ext_share_thresh of occurrences of c in cluster_texts are immediately glued
    to the same lexical Chinese char on one side, c is treated as a fragment of the
    extended string. If that extension chain reaches a longer valid phrase, only the
    complete phrase is kept; if it hits an exact-blocklisted generic term (e.g.
    物业公司) or a >max_len string, the fragment is suppressed as well. Pure
    context-boundary rule; every kept candidate remains a verbatim substring.
    """
    neigh_cache: Dict[str, Tuple[Optional[str], float, float, Optional[str], float, float]] = {}
    bound_share_thresh = 0.25

    def neighbor_stats(c: str):
        if c in neigh_cache:
            return neigh_cache[c]
        left_c: Counter[str] = Counter()
        right_c: Counter[str] = Counter()
        occ = 0
        left_bound = 0
        right_bound = 0
        clen = len(c)
        for t in cluster_texts:
            if c not in t:
                continue
            pos = t.find(c)
            while pos >= 0:
                occ += 1
                if pos > 0:
                    ch = t[pos - 1]
                    if not (0x4E00 <= ord(ch) <= 0x9FFF) or ch in TRUE_PARTICLES:
                        left_bound += 1
                    elif _is_lexical_ext_char(ch):
                        left_c[ch] += 1
                else:
                    left_bound += 1
                end = pos + clen
                if end < len(t):
                    ch2 = t[end]
                    if not (0x4E00 <= ord(ch2) <= 0x9FFF) or ch2 in TRUE_PARTICLES:
                        right_bound += 1
                    elif _is_lexical_ext_char(ch2):
                        right_c[ch2] += 1
                else:
                    right_bound += 1
                pos = t.find(c, pos + clen)
        lc = rc = None
        ls = rs = lb = rb = 0.0
        if occ > 0:
            lb = left_bound / occ
            rb = right_bound / occ
            if left_c:
                lc, lcnt = min(left_c.items(), key=lambda kv: (-kv[1], kv[0]))
                ls = lcnt / occ
            if right_c:
                rc, rcnt = min(right_c.items(), key=lambda kv: (-kv[1], kv[0]))
                rs = rcnt / occ
        res = (lc, ls, lb, rc, rs, rb)
        neigh_cache[c] = res
        return res

    chain_memo: Dict[str, Tuple[bool, Optional[str]]] = {}

    def resolve_chain(c: str) -> Tuple[bool, Optional[str]]:
        if c in chain_memo:
            return chain_memo[c]
        cur = c
        seen = {cur}
        extended = False
        while True:
            lc, ls, lb, rc, rs, rb = neighbor_stats(cur)
            left_can_ext = (lc is not None and ls >= ext_share_thresh and lb < bound_share_thresh)
            right_can_ext = (rc is not None and rs >= ext_share_thresh and rb < bound_share_thresh)
            if len(cur) >= max_len:
                if left_can_ext or right_can_ext:
                    res = (False, None)
                else:
                    res = (False, cur) if extended else (True, None)
                chain_memo[c] = res
                return res
            opts = []
            if left_can_ext:
                opts.append((ls, 0, lc + cur))
            if right_can_ext:
                opts.append((rs, 1, cur + rc))
            if not opts:
                res = (False, cur) if extended else (True, None)
                chain_memo[c] = res
                return res
            opts.sort(key=lambda x: (-x[0], -x[1], x[2]))
            nxt = opts[0][2]
            if not is_valid_phrase_shape(nxt, min_len, max_len):
                res = (False, None)
                chain_memo[c] = res
                return res
            extended = True
            cur = nxt
            if cur in seen:
                break
            seen.add(cur)
        res = (False, cur) if extended else (True, None)
        chain_memo[c] = res
        return res

    pool: set[str] = set()
    extra_targets: set[str] = set()
    for c in eligible:
        keep, target = resolve_chain(c)
        if keep:
            pool.add(c)
        elif target is not None:
            extra_targets.add(target)
    for t in extra_targets:
        if is_valid_phrase_shape(t, min_len, max_len) and df_counter.get(t, 0) >= 2:
            pool.add(t)
    return pool


def _length_factor(n: int) -> float:
    if n == 3:
        return 0.60
    if 4 <= n <= 10:
        return 1.0
    return 0.85


def rank_cluster_phrase_candidates(
    cluster_texts: Sequence[str],
    l2_sample_texts: Sequence[str],
    doc_group_of_sample_idx: Sequence[Any],
    group_sizes: Mapping[Any, int],
    group_key: Any,
    top_shortlist: int = 1000,
    super_pool_size: int = 3000,
    min_len: int = 3,
    max_len: int = 12,
) -> List[Dict[str, Any]]:
    """Rank canonical extractive candidates by doc-nested C-value, c-TF-IDF and lift.

    Pipeline: boundary-aware substrings -> local shape/meta filters -> dominant
    neighbor extension chain canonicalization -> C-value (term frequency weighted
    by standalone non-nested share) + c-TF-IDF + cross-cluster lift + L2 generality
    downweighting. Distinctiveness uses the SAME L2 sample only. All support counts
    are exact substring document counts (`cand in cleaned_text`).
    """
    n_cluster = len(cluster_texts)
    n_l2 = len(l2_sample_texts)
    if n_cluster == 0 or n_l2 == 0:
        return []

    doc_cand_sets = [candidate_strings_for_text(t, min_len, max_len) for t in cluster_texts]
    df_counter: Counter[str] = Counter()
    inv_index: Dict[str, set[int]] = defaultdict(set)
    for di, s in enumerate(doc_cand_sets):
        df_counter.update(s)
        for c in s:
            inv_index[c].add(di)

    min_df = 2 if n_cluster >= 12 else 1
    eligible = [c for c, df in df_counter.items() if df >= min_df]
    canonical_pool = filter_canonical_phrase_pool(
        cluster_texts, df_counter, eligible, min_len=min_len, max_len=max_len
    )
    canonical_list = sorted(
        c for c in canonical_pool if df_counter.get(c, 0) >= 1
    )
    if not canonical_list:
        canonical_list = sorted(eligible)

    super_sorted = sorted(canonical_list, key=lambda c: (-df_counter[c], -len(c), c))[:super_pool_size]
    super_info = [(b, len(b)) for b in super_sorted]

    pre_score = {
        c: df_counter[c] * (len(c) ** 0.65) * (1.15 if len(c) >= 4 else 0.75)
        for c in canonical_list
    }
    shortlist = sorted(canonical_list, key=lambda c: (-pre_score[c], c))[:max(top_shortlist, min(len(canonical_list), 1300))]

    tf_pool = list(dict.fromkeys(shortlist + super_sorted[:800]))
    tf_cluster = {c: sum(t.count(c) for t in cluster_texts) for c in tf_pool}

    group_keys = list(group_sizes.keys())
    n_groups = len(group_keys)
    group_df_all: Dict[str, Dict[Any, int]] = {}

    for c in shortlist:
        cg: Dict[Any, int] = defaultdict(int)
        for i, t in enumerate(l2_sample_texts):
            if c in t:
                cg[doc_group_of_sample_idx[i]] += 1
        in_cluster_df = int(cg.get(group_key, 0))
        if in_cluster_df != df_counter[c] or in_cluster_df != len(inv_index[c]):
            raise AssertionError(
                f"candidate substring df invariant broken for {c!r}: "
                f"{in_cluster_df} != {df_counter[c]} / {len(inv_index[c])}"
            )
        group_df_all[c] = dict(cg)

    results: List[Dict[str, Any]] = []
    for c in shortlist:
        c_docs = inv_index[c]
        in_cluster_df = len(c_docs)
        cg = group_df_all[c]
        in_l2_df = int(sum(cg.values()))
        coverage = in_cluster_df / n_cluster
        in_l2_share = in_l2_df / n_l2
        other_docs_n = max(1, n_l2 - n_cluster)
        other_rate = (in_l2_df - in_cluster_df) / other_docs_n
        lift = (coverage + 0.01) / (other_rate + 0.01)

        rem_docs = set(c_docs)
        len_a = len(c)
        for b, lb in super_info:
            if not rem_docs:
                break
            if lb > len_a and c in b:
                rem_docs.difference_update(inv_index[b])
        unabsorbed_n = len(rem_docs)
        standalone_ratio = unabsorbed_n / in_cluster_df if in_cluster_df else 0.0
        tf_a = float(tf_cluster[c])
        cv_tf = tf_a * (0.20 + 0.80 * standalone_ratio)
        c_value = math.log2(max(2, len_a)) * cv_tf

        groups_present = sum(
            1 for g in group_keys
            if cg.get(g, 0) >= max(1, math.ceil(0.02 * group_sizes[g]))
        )
        idf_class = math.log((1.0 + n_groups) / (1.0 + groups_present)) + 1.0
        ctfidf = coverage * idf_class

        generality_penalty = max(0.10, (1.0 - in_l2_share) ** 1.8)
        score = (
            math.log1p(c_value)
            * (lift ** 0.55)
            * ctfidf
            * (coverage ** 0.9)
            * _length_factor(len_a)
            * generality_penalty
        )
        results.append({
            "phrase": c,
            "score": float(score),
            "c_value": float(c_value),
            "ctfidf": float(ctfidf),
            "lift": float(lift),
            "in_cluster_df": int(in_cluster_df),
            "in_cluster_share": float(coverage),
            "in_l2_sample_n": int(in_l2_df),
            "in_l2_sample_share": float(in_l2_share),
            "in_other_cluster_group_share": float(other_rate),
            "standalone_doc_ratio": float(standalone_ratio),
        })

    results.sort(key=lambda d: (-d["score"], -d["in_cluster_df"], d["phrase"]))
    return results


def _has_containment(a: str, b: str) -> bool:
    return a in b or b in a


def select_primary_and_keyphrases(
    ranked_candidates: Sequence[Mapping[str, Any]],
    already_primary_phrases: Sequence[str],
    cluster_doc_n: int,
    max_keyphrases: int = 3,
    used_keyphrases_global: Optional[set[str]] = None,
) -> Tuple[Optional[Dict[str, Any]], List[str], Dict[str, Any]]:
    """Select one non-redundant primary phrase (3..12 chars) + up to 3 keyphrases."""
    used_kp_global = used_keyphrases_global if used_keyphrases_global is not None else set()
    flags = {
        "primary_support_gate_relaxed": False,
        "primary_redundancy_gate_relaxed": False,
        "selected_candidate_meta": None,
    }
    chosen_primary: Optional[str] = None

    # Support gate ladder: 15% cluster support -> 8% -> >=min(2,n), always verbatim substring.
    min_pref = max(2, int(math.ceil(0.15 * cluster_doc_n))) if cluster_doc_n >= 2 else 1
    min_mid = max(2, int(math.ceil(0.08 * cluster_doc_n))) if cluster_doc_n >= 2 else 1
    min_hard = min(2, cluster_doc_n)
    ladders = (
        (min_pref, True, False),
        (min_mid, True, True),
        (min_hard, True, True),
        (min_hard, False, True),
    )
    chosen_meta: Optional[Dict[str, Any]] = None
    for min_sup, strict_noncontainment, relaxed_flag in ladders:
        for r in ranked_candidates:
            c = r["phrase"]
            if r["in_cluster_df"] < min_sup:
                continue
            if not (3 <= len(c) <= 12) or not is_valid_phrase_shape(c):
                continue
            if c in already_primary_phrases:
                continue
            if strict_noncontainment and any(_has_containment(c, p) for p in already_primary_phrases):
                continue
            chosen_primary = c
            chosen_meta = dict(r)
            flags["primary_support_gate_relaxed"] = bool(relaxed_flag)
            flags["primary_redundancy_gate_relaxed"] = (not strict_noncontainment)
            break
        if chosen_primary is not None:
            break

    if chosen_primary is None:
        return None, [], flags

    flags["selected_candidate_meta"] = chosen_meta

    # Keyphrases: related, non-redundant, >=2 cluster docs, also verbatim substrings.
    keyphrases: List[str] = []
    kp_pref_sup = max(min_hard, int(math.ceil(0.05 * max(1, cluster_doc_n))))
    for allow_global_kp_reuse, min_kp_sup in ((False, kp_pref_sup), (True, min_hard)):
        for r in ranked_candidates:
            kp = r["phrase"]
            if kp == chosen_primary or kp in keyphrases or kp in already_primary_phrases:
                continue
            if not allow_global_kp_reuse and kp in used_kp_global:
                continue
            if not (3 <= len(kp) <= 12) or not is_valid_phrase_shape(kp):
                continue
            if _has_containment(kp, chosen_primary):
                continue
            if any(_has_containment(kp, prev) for prev in keyphrases):
                continue
            if r["in_cluster_df"] < min_kp_sup:
                continue
            keyphrases.append(kp)
            used_kp_global.add(kp)
            if len(keyphrases) >= max_keyphrases:
                break
        if len(keyphrases) >= max_keyphrases:
            break

    return chosen_primary, keyphrases, flags


# ---------------------------------------------------------------------------
# Deterministic water-filling integer allocation (platform and year quotas)
# ---------------------------------------------------------------------------


def water_filling_allocate(
    weights: Mapping[Any, float],
    capacities: Mapping[Any, int],
    total: int,
    caps: Optional[Mapping[Any, float]] = None,
) -> Dict[Any, int]:
    """Allocate integer quotas summing to total, proportional to weights with caps/capacities.

    Deterministic: ties broken by sorted string form of key. Never allocates above
    min(capacity, cap). Caller must ensure sum of effective bounds >= total.
    """
    keys = sorted([k for k in capacities if capacities[k] > 0], key=lambda x: str(x))
    eff_cap: Dict[Any, int] = {}
    for k in keys:
        b = float(capacities[k])
        if caps is not None and k in caps:
            b = min(b, float(caps[k]))
        eff_cap[k] = int(math.floor(b + 1e-9))
    if sum(eff_cap.values()) < total:
        raise ValueError(f"total {total} exceeds sum of effective capacities {sum(eff_cap.values())}")
    if total == 0:
        return {k: 0 for k in capacities}

    active = {k for k in keys if eff_cap[k] > 0}
    fixed: Dict[Any, int] = {}
    rem = total
    while active:
        wvals = {k: max(0.0, float(weights.get(k, 0.0))) for k in active}
        wsum = sum(wvals.values())
        if wsum <= 0:
            wvals = {k: 1.0 for k in active}
            wsum = float(len(active))
        over = [
            k for k in sorted(active, key=str)
            if rem * wvals[k] / wsum > eff_cap[k] + 1e-12
        ]
        if not over:
            break
        for k in over:
            fixed[k] = eff_cap[k]
            active.remove(k)
        rem = total - sum(fixed.values())

    cont: Dict[Any, float] = {k: 0.0 for k in capacities}
    for k, v in fixed.items():
        cont[k] = float(v)
    if active:
        wsum = sum(max(0.0, float(weights.get(k, 0.0))) for k in active)
        for k in active:
            w = max(0.0, float(weights.get(k, 0.0))) if wsum > 0 else 1.0
            denom = wsum if wsum > 0 else float(len(active))
            cont[k] = rem * w / denom

    alloc: Dict[Any, int] = {k: int(math.floor(cont.get(k, 0.0) + 1e-9)) for k in capacities}
    for k in alloc:
        alloc[k] = max(0, min(eff_cap.get(k, 0), alloc[k]))

    left = total - sum(alloc.values())
    # Largest fractional remainder / residual deficit first, deterministic key tie-break.
    while left > 0:
        candidates = [k for k in capacities if alloc[k] < eff_cap.get(k, 0)]
        if not candidates:
            raise RuntimeError("water_filling_allocate ran out of capacity before total")
        candidates.sort(key=lambda k: (-(cont[k] - alloc[k]), str(k)))
        progressed = False
        for k in candidates:
            if left == 0:
                break
            if alloc[k] < eff_cap[k]:
                alloc[k] += 1
                left -= 1
                progressed = True
        if not progressed:
            raise RuntimeError("water_filling_allocate failed to make progress")

    assert sum(alloc.values()) == total
    for k, v in alloc.items():
        assert 0 <= v <= eff_cap.get(k, 0)
    return alloc


def platform_quotas_sqrt_with_cap(
    platform_counts: Mapping[str, int],
    total: int,
    max_platform_share: float = 0.20,
) -> Tuple[Dict[str, int], Dict[str, Any]]:
    """Allocate sample quotas by sqrt(platform count) with <=20% cap when feasible."""
    positive_counts = {str(p): int(c) for p, c in platform_counts.items() if int(c) > 0}
    n_plat = len(positive_counts)
    desired_cap = max(1, int(math.floor(max_platform_share * total + 1e-9)))
    effective_cap = desired_cap
    while sum(min(effective_cap, c) for c in positive_counts.values()) < total:
        effective_cap += 1
    weights = {p: math.sqrt(float(c)) for p, c in positive_counts.items()}
    caps = {p: float(effective_cap) for p in positive_counts}
    quotas = water_filling_allocate(weights, positive_counts, total, caps=caps)
    meta = {
        "platform_cap_configured_share": float(max_platform_share),
        "platform_cap_desired_count": int(desired_cap),
        "platform_cap_effective_count": int(effective_cap),
        "platform_cap_relaxed": bool(effective_cap > desired_cap),
        "n_platforms_pool_eligible": int(n_plat),
    }
    return quotas, meta


def stable_seed(*parts: Any) -> int:
    import hashlib

    payload = "|".join(str(x) for x in parts).encode("utf-8")
    return int.from_bytes(hashlib.sha256(payload).digest()[:8], "big")


# ---------------------------------------------------------------------------
# Controlled excerpt construction (<=80 chars, punctuation-trimmed, PII checked)
# ---------------------------------------------------------------------------


def build_excerpt_around_phrase(text: str, phrase: str, max_chars: int = 80) -> Optional[str]:
    """Excerpt around FIRST occurrence of phrase in cleaned text; <=max_chars; no '...' added."""
    if not text or not phrase:
        return None
    pos = text.find(phrase)
    if pos < 0:
        return None
    pend = pos + len(phrase)
    if pend - pos > max_chars:
        return None
    span = max_chars
    s = max(0, pos - (span - (pend - pos)) // 2)
    s = min(s, pos)
    e = min(len(text), s + span)
    s = max(0, e - span)
    if s > pos:
        s = pos
        e = min(len(text), s + span)

    # Trim left at last strong punctuation before phrase.
    cut_left = -1
    for j, ch in enumerate(text[s:pos]):
        if ch in STRONG_PUNCT:
            cut_left = j
    if cut_left >= 0:
        s = s + cut_left + 1

    # Trim right at first strong punctuation after phrase (inclusive).
    for j, ch in enumerate(text[pend:e]):
        if ch in STRONG_PUNCT:
            e = pend + j + 1
            break

    excerpt = text[s:e].strip(TRIM_EDGE_CHARS)
    if len(excerpt) > max_chars:
        excerpt = excerpt[:max_chars]
    if phrase not in excerpt or "..." in excerpt:
        return None
    return excerpt


def make_cluster_excerpts(
    cleaned_texts: Sequence[str],
    member_indices: Sequence[int],
    member_distances: Sequence[float],
    phrase: str,
    max_excerpts: int = 2,
    max_chars: int = 80,
) -> List[Dict[str, Any]]:
    """Select representative docs nearest centroid among phrase-supporting docs."""
    order = sorted(
        range(len(member_indices)),
        key=lambda k: (float(member_distances[k]), int(member_indices[k])),
    )
    out: List[Dict[str, Any]] = []
    for k in order:
        local_i = int(member_indices[k])
        t = cleaned_texts[local_i]
        if phrase not in t:
            continue
        ex = build_excerpt_around_phrase(t, phrase, max_chars=max_chars)
        if ex is None:
            continue
        scan = scan_pii(ex)
        if pii_total_hits(scan) != 0:
            continue
        if len(ex) > max_chars or len(ex) > 90:
            continue
        out.append({
            "sample_local_index": local_i,
            "excerpt_masked": ex,
            "excerpt_len_chars": len(ex),
            "centroid_cosine_distance": round(float(member_distances[k]), 6),
            "pii_scan_hits_by_type": scan,
        })
        if len(out) >= max_excerpts:
            break
    return out


# ---------------------------------------------------------------------------
# Independent QA reconciliation helpers (compute checks; never hardcode True)
# ---------------------------------------------------------------------------


def verify_l2_issue_support_and_shares(
    public_l2_entry: Mapping[str, Any],
    member_lists: Sequence[Sequence[int]],
    cleaned_sample_texts: Sequence[str],
) -> Dict[str, Any]:
    """Recompute every support count/share and share sum from underlying texts."""
    n = len(cleaned_sample_texts)
    sample_n_field = int(public_l2_entry["sample_n"])
    issues = public_l2_entry["concrete_issues"]
    flat_members = [int(i) for m in member_lists for i in m]
    disjoint_pass = len(flat_members) == len(set(flat_members)) and all(0 <= i < n for i in flat_members)
    member_lists_match_public = len(member_lists) == len(issues)

    verbatim_pass = True
    phrase_nonempty_pass = True
    phrase_unique_pass = True
    phrase_len_pass = True
    keyphrase_pass = True
    support_fields_match_pass = True
    primary_min_two_docs_pass = True
    seen_phrases: set[str] = set()
    detail_mismatches: List[Dict[str, Any]] = []

    for idx, issue in enumerate(issues):
        phrase = issue["phrase"]
        if not isinstance(phrase, str) or not phrase:
            phrase_nonempty_pass = False
        if phrase in seen_phrases:
            phrase_unique_pass = False
        seen_phrases.add(phrase)
        if not isinstance(phrase, str) or not (3 <= len(phrase) <= 12):
            phrase_len_pass = False
        if idx >= len(member_lists):
            verbatim_pass = False
            support_fields_match_pass = False
            continue
        members = list(member_lists[idx])
        cluster_doc_n = len(members)
        if cluster_doc_n <= 0:
            verbatim_pass = False
            continue

        rec_cluster_n = sum(1 for i in members if phrase in cleaned_sample_texts[i])
        rec_l2_n = sum(1 for t in cleaned_sample_texts if phrase in t)
        if rec_cluster_n < 1:
            verbatim_pass = False
        if cluster_doc_n >= 2 and rec_cluster_n < 2:
            primary_min_two_docs_pass = False

        expected = {
            "support_in_cluster_n": rec_cluster_n,
            "support_in_sample_n": cluster_doc_n,
            "support_in_l2_sample_n": rec_l2_n,
        }
        for k, v in expected.items():
            if int(issue[k]) != int(v):
                support_fields_match_pass = False
                detail_mismatches.append({"issue": idx, "field": k, "got": issue[k], "expected": v})

        share_expected = {
            "support_in_cluster_share": rec_cluster_n / cluster_doc_n,
            "support_in_sample_share": cluster_doc_n / sample_n_field,
            "support_in_l2_sample_share": rec_l2_n / sample_n_field,
        }
        for k, v in share_expected.items():
            # Shares are stored rounded to 8 decimals (half-ulp 5e-9); tolerance 1e-8.
            if abs(float(issue[k]) - v) > 1e-8:
                support_fields_match_pass = False
                detail_mismatches.append({"issue": idx, "field": k, "got": issue[k], "expected": v})

        for kp in issue.get("keyphrases", []):
            kp_ok = (
                isinstance(kp, str)
                and 3 <= len(kp) <= 12
                and any(kp in cleaned_sample_texts[i] for i in members)
            )
            if not kp_ok:
                keyphrase_pass = False

    other_n_expected = n - sum(int(i["support_in_sample_n"]) for i in issues)
    other_n_field = int(public_l2_entry["other_unclustered_n"])
    other_share_expected = other_n_expected / n if n else 0.0
    other_share_field = float(public_l2_entry["other_unclustered_share_of_sample"])
    share_sum = sum(float(i["support_in_sample_share"]) for i in issues) + other_share_field
    share_sum_error = abs(share_sum - 1.0)
    other_reconciles = (other_n_field == other_n_expected) and (abs(other_share_field - other_share_expected) <= 1e-8)

    all_cluster_shares_sum_pass = bool(n == sample_n_field and share_sum_error <= 1e-6 and other_reconciles)
    support_reconciliation_pass = bool(
        disjoint_pass
        and member_lists_match_public
        and support_fields_match_pass
        and all_cluster_shares_sum_pass
        and n == sample_n_field
    )
    return {
        "sample_n_matches_texts": bool(n == sample_n_field),
        "cluster_membership_disjoint_and_complete_with_other_pass": bool(disjoint_pass and other_reconciles),
        "phrase_substring_verification_pass": bool(verbatim_pass),
        "primary_min_two_cluster_docs_pass": bool(primary_min_two_docs_pass),
        "all_phrases_nonempty_pass": bool(phrase_nonempty_pass),
        "all_phrases_unique_per_l2_pass": bool(phrase_unique_pass),
        "all_phrases_length_3_to_12_pass": bool(phrase_len_pass),
        "all_keyphrases_verified_pass": bool(keyphrase_pass),
        "support_reconciliation_pass": bool(support_reconciliation_pass),
        "cluster_shares_plus_other_sum_to_one_pass": bool(all_cluster_shares_sum_pass),
        "max_share_sum_abs_error": float(share_sum_error),
        "mismatch_details": detail_mismatches[:20],
    }


def walk_public_strings_and_keys(obj: Any, path: str = "") -> Tuple[List[Tuple[str, str]], List[Tuple[str, str]]]:
    """Return (list of (path, string_value), list of (path, key_name))."""
    strings: List[Tuple[str, str]] = []
    keys: List[Tuple[str, str]] = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            ks = str(k)
            keys.append((path, ks))
            sp = f"{path}.{ks}" if path else ks
            if isinstance(v, str):
                strings.append((sp, v))
            else:
                s2, k2 = walk_public_strings_and_keys(v, sp)
                strings.extend(s2)
                keys.extend(k2)
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            sp = f"{path}[{i}]"
            if isinstance(v, str):
                strings.append((sp, v))
            else:
                s2, k2 = walk_public_strings_and_keys(v, sp)
                strings.extend(s2)
                keys.extend(k2)
    return strings, keys
