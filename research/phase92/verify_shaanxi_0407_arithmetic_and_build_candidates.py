"""Hard arithmetic verification of transcribed Shaanxi 2025 yearbook table 4-7 (public security household registration).

Every city summary row must satisfy: male + female == total AND sum(all transcribed county rows) == city summary total.
Only if all assertions pass do we generate verified candidate rows (exact integer persons / 10000 -> wan, 4 decimals).
"""
import csv, json
from pathlib import Path

P92 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase92_corpus_city_profile")

# Raw transcription in integer persons from 0407.jpg (unit: 人 / person). Table note 1: 公安部门统计数.
DATA = {
    "610100_西安市": {
        "summary": (10282203, 5066187, 5216016),
        "counties": [
            ("新城区", 500911), ("碑林区", 704656), ("莲湖区", 746881), ("灞桥区", 818336),
            ("未央区", 1197168), ("雁塔区", 1565661), ("阎良区", 273366), ("临潼区", 719977),
            ("长安区", 1392145), ("高陵区", 389459), ("鄠邑区", 637891), ("蓝田县", 647680), ("周至县", 688072),
        ],
    },
    "610200_铜川市": {
        "summary": (762036, 391609, 370427),
        "counties": [
            ("王益区", 144887), ("印台区", 160368), ("耀州区", 371877), ("宜君县", 84904),
        ],
    },
    "610300_宝鸡市": {
        "summary": (3682098, 1900885, 1781213),
        "counties": [
            ("渭滨区", 452468), ("金台区", 353036), ("陈仓区", 589414), ("凤翔区", 501905),
            ("岐山县", 442415), ("扶风县", 418909), ("眉县", 316560), ("陇县", 264422),
            ("千阳县", 127668), ("麟游县", 83050), ("凤县", 87071), ("太白县", 45180),
        ],
    },
    "610400_咸阳市": {
        "summary": (5209491, 2685207, 2524284),
        "counties": [
            ("秦都区", 626060), ("渭城区", 416295), ("三原县", 395917), ("泾阳县", 536347),
            ("乾县", 567936), ("礼泉县", 456851), ("永寿县", 199736), ("长武县", 183013),
            ("旬邑县", 281499), ("淳化县", 184378), ("武功县", 420186), ("兴平市", 584454), ("彬州市", 356819),
        ],
    },
    "610500_渭南市": {
        "summary": (5287519, 2693804, 2593715),
        "counties": [
            ("临渭区", 947133), ("华州区", 307156), ("潼关县", 144266), ("大荔县", 690964),
            ("合阳县", 428897), ("澄城县", 357814), ("蒲城县", 751254), ("白水县", 265040),
            ("富平县", 776453), ("韩城市", 386252), ("华阴市", 232290),
        ],
    },
    "610600_延安市": {
        "summary": (2309743, 1201100, 1108643),
        "counties": [
            ("宝塔区", 513038), ("安塞区", 190138), ("延长县", 147196), ("延川县", 177204),
            ("志丹县", 153272), ("吴起县", 143358), ("甘泉县", 85138), ("富县", 151800),
            ("洛川县", 210699), ("宜川县", 119887), ("黄龙县", 45952), ("黄陵县", 114938), ("子长市", 257123),
        ],
    },
    "610700_汉中市": {
        "summary": (3728948, 1926364, 1802584),
        "counties": [
            ("汉台区", 564940), ("南郑区", 576760), ("城固县", 529716), ("洋县", 435693),
            ("西乡县", 404015), ("勉县", 397976), ("宁强县", 313465), ("略阳县", 167043),
            ("镇巴县", 267472), ("留坝县", 40348), ("佛坪县", 31520),
        ],
    },
    "610800_榆林市": {
        "summary": (3852176, 2021245, 1830931),
        "counties": [
            ("榆阳区", 654411), ("横山区", 383497), ("府谷县", 249346), ("靖边县", 363494),
            ("定边县", 359153), ("绥德县", 338934), ("米脂县", 213601), ("佳县", 254159),
            ("吴堡县", 78436), ("清涧县", 203610), ("子洲县", 280487), ("神木市", 473048),
        ],
    },
}

SRC_URL = "https://tjj.shaanxi.gov.cn/upload/2026/zk/html/0407.jpg"
POP_TBL_URL = "https://tjj.shaanxi.gov.cn/upload/2026/zk/html/0405.jpg"

print("=== Running hard double-closure checks on Shaanxi 4-7 transcriptions ===")
verified_city_totals = {}
for k, d in DATA.items():
    cid, cn = k.split("_", 1)
    tot, male, female = d["summary"]
    assert male + female == tot, f"{cn} male+female != total: {male}+{female}={male+female} != {tot}"
    csum = sum(v for _, v in d["counties"])
    if csum != tot:
        raise AssertionError(f"{cn} county sum mismatch: sum({len(d['counties'])} counties)={csum} != summary {tot}")
    wan = round(tot / 10000.0, 4)
    assert abs(wan - tot / 10000.0) < 1e-9
    verified_city_totals[cid] = {"cn": cn, "persons": tot, "wan": wan, "male": male, "female": female}
    print(f"  PASS {cid} {cn}: total={tot}人 ({wan}万人) == male({male})+female({female}) == sum({len(d['counties'])} counties)={csum}  [EXACT DOUBLE CLOSURE]")

# Save verified city totals for audit evidence
(P92 / "shaanxi_2025_hukou_0407_arithmetic_verified.json").write_text(json.dumps(verified_city_totals, ensure_ascii=False, indent=2), encoding="utf-8")

# Read V5 current permanent_pop_wan / registered_pop_wan to decide pair support
v5_csv = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection\02_city_profile\final_master_v5\CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv")
with v5_csv.open(encoding="utf-8-sig", newline="") as f:
    v5 = {r["reporting_city_id"]: r for r in csv.DictReader(f)}

# 0405 resident pop 2025 column values (verified from high-res crop 0405; cross-checked totals like 西安 2024=1317, 全省2024=3953)
PERM_2025_0405_WAN = {
    "610200": 70, "610300": 322, "610400": 404, "610500": 453, "610600": 222, "610700": 313, "610800": 360, "610100": 1324,
}
# Also public precise 2025 permanent pop from official bulletins already verified where available (more precise than yearbook integer display):
# Baoji 2025 bulletin perm=321.56, Yan'an 2025 bulletin perm=221.82 — only used as support if not already in V5 panel, convergence guards all.

out_rows = []
for cid, info in verified_city_totals.items():
    cn = info["cn"]
    wan = info["wan"]
    r_v5 = v5.get(cid)
    if r_v5 is None:
        continue
    reg_missing_in_v5 = not str(r_v5.get("registered_pop_wan", "")).strip()
    # Emit registered_pop_wan if missing in V5 (master single col latest year = 2025)
    if reg_missing_in_v5:
        out_rows.append({
            "city_id": cid, "metric": "registered_pop_wan", "reference_year": 2025, "value": wan, "unit": "万人", "scope": "全市",
            "source_org": "陕西省统计局《陕西统计年鉴》（户籍数据：公安部门年度统计年报）",
            "source_url": SRC_URL, "source_title": "陕西统计年鉴 表4-7 各市、县(市、区)总户数和户籍人口数（2025年）官方原图",
            "evidence_snippet": (
                f"官方《陕西统计年鉴》表4-7“各市、县(市、区)总户数和户籍人口数(2025年)”(Total Households and Population by City and County (2025)，单位：人) "
                f"{cn}全市汇总行：户籍总人口 {info['persons']} 人（折合 {wan} 万人；其中男性 {info['male']} 人 + 女性 {info['female']} 人 = {info['persons']} 人，"
                f"且全市下辖各区县户籍人口加总经程序校验严格等于市汇总行 {info['persons']} 人，双重算术闭合零误差）。表注1原文：“注1.本表数据为公安部门统计数。”"
                f"（英文注a: obtained from the annual reports of the Bureau of Public Security — 公安机关户籍登记统计年报总量，非抽样调查数、非户籍常住子集；2025年年度户籍统计时点口径）。"
            ),
            "extraction_method": "official_yearbook_hukou_table_vision_and_arithmetic_verified",
            "year_basis": "official_yearbook_table_4_7_hukou_year_2025",
            "score": 94.0, "retrieved_at": "2026-12-23T07:50:00Z", "task_id": "p92_sx_0407_hukou_double_closed_verified",
        })
    # Pair support for M: if V5 permanent_pop_year is 2025, M auto-pairs 2025. If V5 perm is missing or not 2025, add 2025 perm support row (marked allow_pair_support, convergence-guarded)
    v5_py = str(r_v5.get("permanent_pop_year") or "").strip()
    if reg_missing_in_v5 and v5_py != "2025":
        perm25 = PERM_2025_0405_WAN.get(cid)
        if perm25 is not None:
            out_rows.append({
                "city_id": cid, "metric": "permanent_pop_wan", "reference_year": 2025, "value": float(perm25), "unit": "万人", "scope": "全市",
                "source_org": "陕西省统计局《陕西统计年鉴》",
                "source_url": POP_TBL_URL, "source_title": "陕西统计年鉴 表4-5 各市(区)常住人口和城镇人口比重官方原图",
                "evidence_snippet": (
                    f"官方《陕西统计年鉴》表4-5“各市(区)常住人口和城镇人口比重”(Usual Residents and Proportion of Urban Population by City(District)，单位：万人) "
                    f"{cn}行 2025 年列常住人口明示值 {perm25} 万人（表头年份列 2010–2025 序列经裁剪高清核对，全省2025列3936万人、西安2025列1324万人列对齐验证；"
                    f"本行仅作与同年表4-7公安部门2025年户籍统计人口 {wan} 万人组成同年2025同全市配对M的面板配对支撑，scope=全市全年末常住口径）。"
                ),
                "extraction_method": "official_yearbook_resident_pop_same_year_pair_support",
                "year_basis": "official_yearbook_table_4_5_resident_year_2025",
                "score": 85.0, "retrieved_at": "2026-12-23T07:50:00Z", "task_id": "p92_sx_0405_perm_pair_support",
                "allow_pair_support": True,
            })

(P92 / "extra_shaanxi_regpop_verified.json").write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
print("\nGenerated Shaanxi regpop + pair-support candidate rows:", len(out_rows))
for r in out_rows:
    print("  ", r["city_id"], r["metric"], r["reference_year"], r["value"], "support" if r.get("allow_pair_support") else "")
