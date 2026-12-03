"""Deterministic weak-label rules A/B.

A: weighted keyword evidence. B: phrase/regular-expression evidence with
exclusions, negation checks, and safety escalation. Neither is a gold classifier.
"""
from __future__ import annotations

import math
import re
from typing import Any, Iterable, Mapping

from .models import ClassificationResult
from .taxonomy import Taxonomy

TERMS_BY_LABEL: dict[str, tuple[str, ...]] = {
    "c01_housing": ("住房", "房屋", "小区", "开发商", "物业", "交房", "房产", "公积金", "拆迁", "安置房", "装修"),
    "c02_urban_planning_construction_renewal": ("老旧小区", "城市规划", "市政", "基础设施", "工程建设", "城市更新"),
    "c03_urban_management": ("城管", "占道", "违停", "摊贩", "路灯", "市容", "乱堆乱放", "违法建设", "环卫"),
    "c04_public_utilities": ("供水", "停水", "水压", "供电", "停电", "电压", "燃气", "供热", "通信"),
    "c05_transport": ("公交", "地铁", "道路", "交通", "停车", "红绿灯", "机动车", "非机动车", "拥堵", "出租车", "路况"),
    "c06_education": ("学校", "教育", "入学", "学区", "幼儿园", "教师", "培训机构", "招生", "划片"),
    "c07_healthcare": ("医院", "医疗", "医保", "卫生", "看病", "药品", "诊所", "疫苗", "挂号"),
    "c08_social_security_assistance": ("社保", "养老", "低保", "救助", "残疾", "退休", "保障房", "临时救助"),
    "c09_labor_employment_income": ("工资", "欠薪", "劳动", "就业", "加班", "劳动合同", "失业", "薪水", "克扣"),
    "c10_environmental_pollution": ("污染", "环保", "废气", "河道", "污水", "异味", "空气", "排放", "噪声", "噪音", "黑臭"),
    "c11_public_safety": ("消防", "安全", "公安", "治安", "危险", "报警", "火灾", "坍塌", "爆炸", "安全隐患"),
    "c12_market_regulation_consumer": ("消费", "退款", "商家", "价格", "市场监管", "食品", "质量", "欺诈", "退货", "维权"),
    "c13_finance": ("银行", "保险", "理财", "非法集资", "贷款", "理赔", "退保"),
    "c14_culture_sports_tourism": ("旅游", "景区", "酒店", "文化", "演出", "文旅", "文体", "体育馆"),
    "c15_agriculture_rural": ("农业", "农村", "惠农", "土地承包", "农产品", "种植", "养殖"),
    "c16_civil_affairs": ("婚姻", "殡葬", "社会组织", "社区", "登记", "邻里"),
    "c17_government_services": ("办证", "审批", "政务", "窗口", "户口", "热线", "不作为", "推诿", "户籍"),
    "c18_other_comprehensive": ("综合事项", "多方面问题", "其他事项"),
}
NEGATION_RE = re.compile(r"(?:没有|未发生|无|不存在|并非|不是|消除)(?:任何|明显|相关|的|污染|隐患|问题|噪声|噪音|风险)*")
SAFETY_TERMS = ("火灾", "坍塌", "爆炸", "燃气泄漏", "漏电", "生命危险", "人身安全", "安全隐患")


def normalize_text(title: str | None, body: str | None, reply_body: str | None = None) -> str:
    # Replies are deliberately excluded: they are not the resident's appeal.
    return "\n".join(str(value) for value in (title, body) if value is not None and str(value).strip())


class RuleClassifier:
    def __init__(self, taxonomy: Taxonomy, rule: str = "B"):
        if rule.upper() not in {"A", "B"}:
            raise ValueError("rule must be A or B")
        self.taxonomy = taxonomy
        self.rule = rule.upper()
        config = taxonomy.config["rules"]
        self.min_text_length = int(config["min_text_length"])
        self.max_text_length = int(config["max_text_length"])
        self.threshold = float(config["default_accept_threshold"])
        self.keyword_weights = dict(config["keyword_weights"])
        self.phrase_rules = tuple(config["phrase_rules_b"])
        self.model_version = str(config["version_a" if self.rule == "A" else "version_b"])

    def _reject(self, reason: str) -> ClassificationResult:
        return ClassificationResult(
            label_id=None, label_name=None, score=0.0, score_type="rule_weight",
            threshold=self.threshold, classification_status="unclassified",
            review_status="pending_review", model_version=self.model_version,
            taxonomy_version=self.taxonomy.version, backend=f"rule_{self.rule.lower()}",
            reason=reason, reject_reason=reason,
        )

    def _result(self, text: str, scores: dict[str, float], matched: dict[str, list[str]], reason: str) -> ClassificationResult:
        if not scores:
            return self._reject("no_rule_evidence")
        ranked = sorted(scores.items(), key=lambda item: (-item[1], item[0]))
        label_id, raw_score = ranked[0]
        # Saturating transform keeps a rule score interpretable without calling it probability.
        score = raw_score / (1.0 + raw_score)
        candidates = tuple({
            "label_id": candidate_id,
            "label_name": self.taxonomy.require_label(candidate_id).name,
            "score": candidate_score / (1.0 + candidate_score),
            "matched_terms": matched.get(candidate_id, []),
        } for candidate_id, candidate_score in ranked[:3])
        return ClassificationResult(
            label_id=label_id, label_name=self.taxonomy.require_label(label_id).name,
            score=round(score, 6), score_type="rule_weight_not_probability",
            threshold=self.threshold, classification_status="weak_labeled",
            review_status="weak_labeled", model_version=self.model_version,
            taxonomy_version=self.taxonomy.version, backend=f"rule_{self.rule.lower()}",
            reason=reason, candidate_labels=candidates,
        )

    def classify(self, title: str | None, body: str | None, reply_body: str | None = None) -> ClassificationResult:
        text = normalize_text(title, body, reply_body).strip()
        if len(text) < self.min_text_length:
            return self._reject("empty_or_too_short")
        text = text[: self.max_text_length]
        if self.rule == "A":
            return self._classify_a(text)
        return self._classify_b(text)

    def _keyword_evidence(self, text: str) -> tuple[dict[str, float], dict[str, list[str]]]:
        scores: dict[str, float] = {}
        matched: dict[str, list[str]] = {}
        for label_id, terms in TERMS_BY_LABEL.items():
            hits: list[str] = []
            score = 0.0
            for term in terms:
                count = text.count(term)
                if count:
                    hits.append(term)
                    score += float(self.keyword_weights.get(term, 1.0)) * min(count, 3)
            if score:
                scores[label_id] = score
                matched[label_id] = hits
        return scores, matched

    def _classify_a(self, text: str) -> ClassificationResult:
        scores, matched = self._keyword_evidence(text)
        return self._result(text, scores, matched, "weighted_keyword_rule_A")

    def _classify_b(self, text: str) -> ClassificationResult:
        scores, matched = self._keyword_evidence(text)
        for rule in self.phrase_rules:
            label_id = str(rule["label_id"])
            excluded = any(re.search(pattern, text) for pattern in rule.get("exclude_patterns", []))
            if excluded:
                continue
            for pattern in rule["patterns"]:
                for match in re.finditer(pattern, text):
                    before = text[max(0, match.start() - 6): match.start()]
                    if NEGATION_RE.search(before):
                        continue
                    scores[label_id] = scores.get(label_id, 0.0) + float(rule["weight"])
                    matched.setdefault(label_id, []).append(match.group(0)[:40])
        # A genuine safety phrase is a weak priority signal, never a gold annotation.
        if any(term in text for term in SAFETY_TERMS) and "c11_public_safety" in scores:
            scores["c11_public_safety"] += 1.0
        return self._result(text, scores, matched, "phrase_regex_rule_B_with_exclusions")

    def classify_many(self, rows: Iterable[Mapping[str, Any]], text_columns: tuple[str, ...] = ("title", "body")) -> list[ClassificationResult]:
        return [self.classify(row.get(text_columns[0]), row.get(text_columns[1])) for row in rows]

    def predict_batch(self, texts: Iterable[str]) -> list[ClassificationResult]:
        """Batch-compatible adapter used by the real-throughput benchmark."""
        return [self.classify(text, None) for text in texts]

    def metadata(self) -> dict[str, Any]:
        return {
            "backend": f"rule_{self.rule.lower()}", "model_version": self.model_version,
            "taxonomy_version": self.taxonomy.version, "weak_label_only": True,
            "score_type": "rule_weight_not_probability", "accept_threshold": self.threshold,
            "description": "Rule A weighted keywords" if self.rule == "A" else "Rule B phrase regex, exclusions, negation and safety priority",
        }


def softmax(values: list[float]) -> list[float]:
    maximum = max(values)
    exponentials = [math.exp(value - maximum) for value in values]
    total = sum(exponentials)
    return [value / total for value in exponentials]
