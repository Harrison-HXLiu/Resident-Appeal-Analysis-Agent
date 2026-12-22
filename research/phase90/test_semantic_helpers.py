"""Pytest unit tests for RADS Phase 9 semantic helpers (synthetic non-PII data only).

Run locally:
  PYTHONNOUSERSITE=1 D:/Anaconda_envs/PulseWeave/python.exe -s -X utf8 -m pytest \
    repo/research/phase90/test_semantic_helpers.py -q
"""

from __future__ import annotations

import copy

import pytest

import semantic_evidence_core as core


def _make_synthetic_clusters():
    """Three synthetic complaint themes sharing generic wrapper wording."""
    wrappers = [
        "关于小区物业管理的问题，居民多次向平台反映，",
        "尊敬的领导您好，关于小区物业管理的问题想反映一下，",
        "我们是普通住户，就小区物业管理的问题留言咨询，",
    ]
    topics = [
        [
            "电梯故障频发维修响应迟缓",
            "电梯停运半个月维修配件迟迟不到位",
            "电梯困人事件后维保单位检修记录不透明",
            "电梯故障维修基金申请进度缓慢",
            "老旧电梯更换方案迟迟未公示",
            "电梯维修报价偏高业主持反对意见",
            "电梯运行异响严重维保敷衍了事",
            "电梯年检标志过期未及时更换",
            "高层电梯长期停运老人上下楼困难",
            "电梯故障报修后物业拖延处理",
            "电梯钢缆磨损存在安全隐患急需检修",
            "电梯维修质量差反复出故障",
        ],
        [
            "维修基金使用明细未向业主公开",
            "动用维修基金未经业主表决同意",
            "维修基金账户利息去向不清楚",
            "公共收益与维修基金账目混淆",
            "维修基金续筹标准不合理",
            "外墙维修动用维修基金比例过高",
            "维修基金审计报告未公示",
            "紧急维修基金拨付流程繁琐",
            "维修基金使用范围认定存在争议",
            "申请维修基金材料要求反复变更",
            "维修基金分摊金额计算不透明",
            "小区维修基金余额查询困难",
        ],
        [
            "物业收费标准与服务质量明显不匹配",
            "物业费涨价未经过业主大会表决",
            "空置房物业费减免政策未落实",
            "物业重复收取能耗费和公摊水电费",
            "物业费催缴方式简单粗暴态度恶劣",
            "停车位管理费上涨缺乏依据",
            "物业收费明细公示内容含糊不清",
            "预缴物业费赠送承诺未兑现",
            "物业擅自提高垃圾清运费标准",
            "装修押金退还时被物业无故扣费",
            "物业费发票开具拖延不给收据",
            "多层与高层物业收费差异不合理",
        ],
    ]
    clusters_texts = []
    l2_texts = []
    doc_group = []
    for g, phrases in enumerate(topics):
        texts_g = []
        for i, p in enumerate(phrases):
            t = wrappers[i % len(wrappers)] + p + "，希望尽快核查具体情况并反馈处理结果。"
            cleaned = core.clean_text(t)
            texts_g.append(cleaned)
            l2_texts.append(cleaned)
            doc_group.append(f"G{g}")
        clusters_texts.append(texts_g)
    group_sizes = {f"G{g}": len(clusters_texts[g]) for g in range(3)}
    return clusters_texts, l2_texts, doc_group, group_sizes


def test_pii_scanner_canaries_and_redaction():
    res = core.run_pii_canary_tests()
    assert res["pass"] is True
    assert all(res["per_category_detected"].values())
    assert sum(1 for c in res["cases"] if not c["pass"]) == 0

    # Explicit independent assertions per category.
    cases = [
        ("mobile", "拨打13912345678"),
        ("landline", "电话027-87654321"),
        ("id_card", "证件110101199003078888"),
        ("bank_card", "卡6217000010023456789"),
        ("email", "邮箱someone@example.org"),
    ]
    for key, txt in cases:
        assert core.scan_pii(txt)[key] >= 1
        cleaned = core.clean_text(txt)
        assert core.pii_total_hits(core.scan_pii(cleaned)) == 0

    # Boundary handling: 12-digit run is not falsely counted as an 11-digit mobile.
    assert core.scan_pii("编号113912345678901")["mobile"] == 0


def test_clean_text_html_url_ellipsis_and_fullwidth():
    raw = "<p>尊敬的领导</p>详见 https://example.com/page?id=13812345678 …… 联系电话１３８１２３４５６７８，电梯的故障维修不及时。"
    cleaned = core.clean_text(raw)
    assert "<p>" not in cleaned and "http" not in cleaned
    assert "..." not in cleaned and "…" not in cleaned
    assert core.pii_total_hits(core.scan_pii(cleaned)) == 0
    assert cleaned == core.clean_text(raw)
    assert "电梯" in cleaned


def test_exact_blocklist_does_not_block_specific_containing_words():
    assert not core.is_valid_phrase_shape("相关问题")
    assert not core.is_valid_phrase_shape("管理部门")
    # Must NOT block longer specific phrases merely for containing 问题 or 管理.
    assert core.is_valid_phrase_shape("电梯管理制度")
    assert core.is_valid_phrase_shape("电梯质量问题")
    assert core.is_valid_phrase_shape("维修基金管理争议")


def test_candidate_substring_invariant():
    clusters_texts, l2_texts, _, _ = _make_synthetic_clusters()
    probes = [
        "电梯故障维修", "维修基金", "物业费标准", "物业管理", "维修", "电梯",
        "故障维修", "基金使用", "乱收费", "收费明细", "业主大会", "维修基金使用",
    ]
    for t in l2_texts:
        cands = core.candidate_strings_for_text(t)
        for c in cands:
            assert c in t
            assert 3 <= len(c) <= 12
            assert core.is_valid_phrase_shape(c)
        for p in probes:
            expected = (p in t) and core.is_valid_phrase_shape(p)
            assert (p in cands) == expected


def test_cluster_phrase_selection_and_distinctiveness():
    clusters_texts, l2_texts, doc_group, group_sizes = _make_synthetic_clusters()
    chosen = []
    all_kp_used = set()
    per_cluster_picked = []
    for g, texts_g in enumerate(clusters_texts):
        ranked = core.rank_cluster_phrase_candidates(
            cluster_texts=texts_g,
            l2_sample_texts=l2_texts,
            doc_group_of_sample_idx=doc_group,
            group_sizes=group_sizes,
            group_key=f"G{g}",
        )
        assert ranked, f"no candidates for synthetic cluster {g}"
        p, kps, flags = core.select_primary_and_keyphrases(
            ranked, chosen, len(texts_g), max_keyphrases=3,
            used_keyphrases_global=all_kp_used,
        )
        assert p is not None
        chosen.append(p)
        per_cluster_picked.append((g, p, kps, ranked))

        # Substring and support gates on synthetic data.
        rec_cluster = sum(1 for t in texts_g if p in t)
        assert rec_cluster >= 2
        assert 3 <= len(p) <= 12
        for kp in kps:
            assert 3 <= len(kp) <= 12
            assert any(kp in t for t in texts_g)

    # Primaries unique and pairwise non-containing under normal gate 1.
    assert len(set(chosen)) == 3
    for i in range(len(chosen)):
        for j in range(i + 1, len(chosen)):
            assert chosen[i] not in chosen[j] and chosen[j] not in chosen[i]

    # Generic wrapper phrases common to all clusters should score below specific chosen ones.
    for g, p, kps, ranked in per_cluster_picked:
        score_map = {r["phrase"]: r["score"] for r in ranked}
        if "物业管理" in score_map:
            assert score_map[p] > score_map["物业管理"]


def test_boundary_chain_canonicalization_suppresses_fragments():
    docs = []
    for i in range(14):
        docs.append(core.clean_text(f"小区{i}期，前期物业服务合同未公示，物业公司收取费用。"))
    for i in range(12):
        docs.append(core.clean_text(f"参保人{i}需要异地就医备案，异地就医备案流程繁琐。"))
    # Add boundary-varied contexts for complete terms.
    docs.append(core.clean_text("前期物业纠纷与前期物业收费问题。"))
    docs.append(core.clean_text("异地就医报销比例与异地就医结算问题。"))

    cand_df = {}
    for t in docs:
        for c in core.candidate_strings_for_text(t):
            cand_df[c] = cand_df.get(c, 0) + 1
    eligible = [c for c, df in cand_df.items() if df >= 2]
    pool = core.filter_canonical_phrase_pool(docs, cand_df, eligible)

    # Substring fragments and fragments of blocklisted generic terms are suppressed.
    assert "期物业" not in pool
    assert "业公司" not in pool
    assert "地就医备案" not in pool
    # Complete longer phrases survive and are verbatim substrings.
    assert "异地就医备案" in pool
    assert any(c.startswith("前期物业") for c in pool)
    for c in pool:
        assert core.is_valid_phrase_shape(c)
        assert sum(c in t for t in docs) == cand_df[c]


def test_water_filling_and_platform_cap():
    # >=5 platforms with sufficient counts: 20% cap is feasible (4*20%=80% < 100%).
    counts = {
        "plat_zj": 10000, "plat_qd": 5000, "plat_ls": 2000,
        "plat_cd": 1800, "plat_sy": 1500, "plat_hf": 1200,
    }
    q1, meta1 = core.platform_quotas_sqrt_with_cap(counts, 400, 0.20)
    q2, _ = core.platform_quotas_sqrt_with_cap(counts, 400, 0.20)
    assert q1 == q2
    assert sum(q1.values()) == 400
    assert meta1["platform_cap_relaxed"] is False
    assert max(q1.values()) <= 80

    # Only 4 platforms: 20% each cannot reach 100%, so cap must relax and be flagged.
    q4, meta4 = core.platform_quotas_sqrt_with_cap(
        {"a": 1000, "b": 1000, "c": 1000, "d": 1000}, 400, 0.20
    )
    assert sum(q4.values()) == 400
    assert meta4["platform_cap_relaxed"] is True

    # Capacity bounds and infeasible cap relaxation.
    q_cap, _ = core.platform_quotas_sqrt_with_cap({"a": 1000, "b": 30, "c": 30}, 100, 0.20)
    assert sum(q_cap.values()) == 100
    assert q_cap["b"] <= 30 and q_cap["c"] <= 30 and q_cap["a"] <= 100

    q_two, meta_two = core.platform_quotas_sqrt_with_cap({"a": 1000, "b": 1000}, 100, 0.20)
    assert sum(q_two.values()) == 100
    assert meta_two["platform_cap_relaxed"] is True

    with pytest.raises(ValueError):
        core.water_filling_allocate({"a": 1.0}, {"a": 5}, 10)


def test_excerpt_builder_nearest_centroid_and_pii_clean():
    phrase = "电梯故障维修"
    docs = [
        core.clean_text("开头短句，" + phrase + "不及时，请尽快处理。"),
        core.clean_text("另一条无关内容。" * 8 + phrase + "进度缓慢，联系电话13812345678。"),
        core.clean_text("第三条也包含。" + phrase + "报价存在争议。" * 10 + "结尾。"),
        core.clean_text("完全不含目标短语的文档内容。" * 5),
    ]
    # Distances: doc 3 nearest overall (but lacks phrase), doc 1 next, doc 0 third, doc 2 farthest.
    # Among phrase-containing docs nearest are doc 1 and doc 0 (or doc 0 depending values).
    members = [0, 1, 2, 3]
    dists = [0.20, 0.10, 0.50, 0.01]
    exs = core.make_cluster_excerpts(docs, members, dists, phrase, max_excerpts=2, max_chars=80)
    assert len(exs) == 2
    chosen_indices = [e["sample_local_index"] for e in exs]
    # doc 1 (0.10) and doc 0 (0.20) are nearest among phrase-supporting docs (doc 2 is 0.50).
    assert chosen_indices == [1, 0]
    for e in exs:
        s = e["excerpt_masked"]
        assert phrase in s
        assert len(s) <= 80 <= 90
        assert "..." not in s
        assert core.pii_total_hits(core.scan_pii(s)) == 0
        assert s in docs[e["sample_local_index"]]


def _build_public_entry_for_verify():
    clusters_texts, l2_texts, doc_group, group_sizes = _make_synthetic_clusters()
    texts = list(l2_texts)
    member_lists = []
    offset = 0
    for g in clusters_texts:
        member_lists.append(list(range(offset, offset + len(g))))
        offset += len(g)

    issues = []
    n = len(texts)
    already = []
    used_kp = set()
    for g, m in enumerate(member_lists):
        texts_g = [texts[i] for i in m]
        ranked = core.rank_cluster_phrase_candidates(
            cluster_texts=texts_g,
            l2_sample_texts=texts,
            doc_group_of_sample_idx=doc_group,
            group_sizes=group_sizes,
            group_key=f"G{g}",
        )
        phrase, keyphrases, _ = core.select_primary_and_keyphrases(
            ranked, already, len(m), max_keyphrases=3, used_keyphrases_global=used_kp
        )
        assert phrase is not None
        already.append(phrase)
        cn = len(m)
        rec_cluster = sum(1 for i in m if phrase in texts[i])
        rec_l2 = sum(1 for t in texts if phrase in t)
        issues.append({
            "phrase": phrase,
            "keyphrases": keyphrases,
            "support_in_cluster_n": rec_cluster,
            "support_in_cluster_share": rec_cluster / cn,
            "support_in_sample_n": cn,
            "support_in_sample_share": cn / n,
            "support_in_l2_sample_n": rec_l2,
            "support_in_l2_sample_share": rec_l2 / n,
        })
    other_n = n - sum(i["support_in_sample_n"] for i in issues)
    entry = {
        "sample_n": n,
        "concrete_issues": issues,
        "other_unclustered_n": other_n,
        "other_unclustered_share_of_sample": other_n / n,
    }
    return entry, member_lists, texts


def test_support_and_share_verification_detects_tampering():
    entry, member_lists, texts = _build_public_entry_for_verify()

    ok = core.verify_l2_issue_support_and_shares(entry, member_lists, texts)
    assert ok["phrase_substring_verification_pass"] is True
    assert ok["support_reconciliation_pass"] is True
    assert ok["cluster_shares_plus_other_sum_to_one_pass"] is True
    assert ok["all_phrases_unique_per_l2_pass"] is True
    assert ok["all_keyphrases_verified_pass"] is True

    # Tamper 1: wrong L2 support count -> support_reconciliation_pass must be False.
    bad1 = copy.deepcopy(entry)
    bad1["concrete_issues"][0]["support_in_l2_sample_n"] += 1
    r1 = core.verify_l2_issue_support_and_shares(bad1, member_lists, texts)
    assert r1["support_reconciliation_pass"] is False

    # Tamper 2: fabricated non-substring phrase -> phrase_substring_verification_pass False.
    bad2 = copy.deepcopy(entry)
    bad2["concrete_issues"][1]["phrase"] = "火星基地拆迁补偿款"
    r2 = core.verify_l2_issue_support_and_shares(bad2, member_lists, texts)
    assert r2["phrase_substring_verification_pass"] is False

    # Tamper 3: duplicate phrase -> uniqueness check False.
    bad3 = copy.deepcopy(entry)
    bad3["concrete_issues"][1]["phrase"] = bad3["concrete_issues"][0]["phrase"]
    r3 = core.verify_l2_issue_support_and_shares(bad3, member_lists, texts)
    assert r3["all_phrases_unique_per_l2_pass"] is False

    # Tamper 4: non-verbatim keyphrase -> keyphrase check False.
    bad4 = copy.deepcopy(entry)
    bad4["concrete_issues"][0]["keyphrases"] = ["完全编造短语不存在"]
    r4 = core.verify_l2_issue_support_and_shares(bad4, member_lists, texts)
    assert r4["all_keyphrases_verified_pass"] is False
