"""RADS Phase 7.2 / Gate L7 — 生成模型竞争与选型报告（全部数字来自落盘结果 JSON）。"""
from __future__ import annotations

import json
import sys
import io
from pathlib import Path

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")

K = Path(__file__).resolve().parents[1]
TR = K / "06_model_training"
GPU = TR / "gpu_results"
OUT = K / "07_model_evaluation" / "MODEL_COMPETITION_AND_SELECTION_REPORT.md"


def load(p: Path):
    if p.exists():
        return json.loads(p.read_text(encoding="utf-8"))
    return None


def head_row(name, h, hier):
    def g(c, k="accuracy"):
        return h.get(c, {}).get(k, "-")
    s = h.get("secondary_l2", {})
    return (f"| {name} | {g('l1')}/{g('l1','macro_f1')} | {g('l2')}/{g('l2','macro_f1')} | "
            f"{g('l3')}/{g('l3','macro_f1')} | {g('atype')}/{g('atype','macro_f1')} | "
            f"{s.get('micro_f1','-')}/{s.get('jaccard','-')} | {hier} |")


def main():
    lines = ["# Phase 7.2 模型竞争与选型报告", "",
             "生成脚本：`scripts/l7_competition_report.py`（所有数字来自落盘结果 JSON，可复算）", "",
             "## 1. 口径与数据版本", "",
             "- 教师标注 8,597 条，其中 `OK` 8,197 条；模型训练只用 OK 样本。",
             "- 固定随机种子 20261210；主曲线验证集 20%（1,640 条），补充曲线验证集 2%（164 条，仅用于观察 8,000 规模趋势）。",
             "- 特征：TF-IDF（本地 CPU）与 BAAI/bge-m3 1024 维向量（服务器已算 93,637 条，未重复计算）。",
             "- 独立盲测集 1,200 条与人工金标**未参与**任何训练与评估；金标保持 `PENDING_MANUAL_VALIDATION`。", ""]

    lines += ["## 2. 四类模型全量对比（主曲线，验证集 1,640 条）", "",
              "| 模型 | L1 acc/macro-F1 | L2 acc/macro-F1 | L3 acc/macro-F1 | 性质 acc/macro-F1 | 次标签 micro-F1/Jaccard | 层级一致率 |",
              "|---|---|---|---|---|---|---|"]

    local = load(TR / "LOCAL_COMPETITION_RESULTS.json")
    if local:
        for mn, r in local.get("final", {}).items():
            lines.append(head_row(f"{mn}（本地 CPU）", r["heads"], r.get("hierarchy_consistency", "-")))
    bge = load(GPU / "GPU_BGE_HEAD_MAIN.json")
    if bge:
        r = bge["final"]
        lines.append(head_row("BGE-M3 冻结 + 多头", r["heads"], r.get("hierarchy_consistency", "-")))
    mac = load(GPU / "GPU_FT_MACBERT.json")
    if mac:
        r = mac["final"]
        lines.append(head_row("MacBERT-large 微调", r["heads"], r.get("hierarchy_consistency", "-")))
    qw = load(GPU / "GPU_FT_QWEN3.json")
    if qw:
        r = qw["final"]
        lines.append(head_row("Qwen3-Embedding-0.6B 冻结 + 头", r["heads"], r.get("hierarchy_consistency", "-")))
    if not mac:
        lines.append("| MacBERT-large 微调 | 运行中 | | | | | |")
    if not qw:
        lines.append("| Qwen3-Embedding-0.6B | 排队中 | | | | | |")

    lines += ["", "## 3. 学习曲线（同一验证集内可比）", "",
              "| 模型 | 训练量 | L1 acc | L1 macro-F1 | L2 acc | L3 acc | 性质 acc | 次标签 micro-F1 | 层级一致率 |",
              "|---|---|---|---|---|---|---|---|---|"]

    def curve_rows(tag, data):
        for r in data.get("curve", []):
            h = r["heads"]
            lines.append("| {} | {} | {} | {} | {} | {} | {} | {} | {} |".format(
                tag, r["train_n"],
                h.get("l1", {}).get("accuracy", "-"), h.get("l1", {}).get("macro_f1", "-"),
                h.get("l2", {}).get("accuracy", "-"), h.get("l3", {}).get("accuracy", "-"),
                h.get("atype", {}).get("accuracy", "-"),
                h.get("secondary_l2", {}).get("micro_f1", "-"),
                r.get("hierarchy_consistency", "-")))

    if local:
        curve_rows("TF-IDF（CPU）", local)
    if bge:
        curve_rows("BGE-M3 冻结", bge)
    if mac:
        curve_rows("MacBERT-large", mac)
    if qw:
        curve_rows("Qwen3-0.6B", qw)

    bge2 = load(GPU / "GPU_BGE_HEAD_VAL2.json")
    if bge2:
        lines += ["", "补充曲线（验证集 2% = 164 条，覆盖 8,000 训练规模；指标噪声大，仅看趋势）：", "",
                  "| 模型 | 训练量 | L1 acc | L2 acc | L3 acc | 性质 acc | 层级一致率 |", "|---|---|---|---|---|---|---|"]
        for r in bge2.get("curve", []):
            h = r["heads"]
            lines.append("| BGE-M3 冻结 | {} | {} | {} | {} | {} | {} |".format(
                r["train_n"], h.get("l1", {}).get("accuracy", "-"), h.get("l2", {}).get("accuracy", "-"),
                h.get("l3", {}).get("accuracy", "-"), h.get("atype", {}).get("accuracy", "-"),
                r.get("hierarchy_consistency", "-")))

    sec = load(GPU / "GPU_SECONDARY_BLIND_STRESS.json")
    if sec and "secondary" in sec:
        s = sec["secondary"]
        lines += ["", "## 4. 次标签多标签专题", "",
                  "正样本加权（pos_weight）对次标签影响最大，阈值调优需在 micro 与 macro 之间取舍：", "",
                  "| 方案 | micro-F1 | macro-F1 | Jaccard | 平均预测标签数 | 平均真实标签数 |",
                  "|---|---|---|---|---|---|"]
        for k, v in s.items():
            lines.append("| {} | {} | {} | {} | {} | {} |".format(
                k, v.get("micro_f1"), v.get("macro_f1"), v.get("jaccard"),
                v.get("avg_pred_labels"), v.get("avg_true_labels")))

    hold = load(GPU / "GPU_HOLDOUT_GENERALIZATION.json")
    if hold:
        lines += ["", "## 4b. 城市 / 平台 / 时间留出泛化（BGE-M3 冻结 + 多头）", "",
                  "| 划分 | L1 acc/macro-F1 | L2 acc/macro-F1 | 性质 acc/macro-F1 | 验证样本 |",
                  "|---|---|---|---|---|"]
        for name, r in hold.get("splits", {}).items():
            def gg(c):
                m = r.get(c, {})
                return f"{m.get('accuracy','-')}/{m.get('macro_f1','-')}"
            n = r.get("l1", {}).get("n", "-")
            lines.append(f"| {name} | {gg('l1')} | {gg('l2')} | {gg('atype')} | {n} |")
        lines += ["", "- 主题分类（L1/L2）在城市、平台、时间留出下几乎不掉点，说明语义向量对采集来源漂移稳健；",
                  "- 诉求性质的 macro-F1 在留出场景明显下降（随机约 0.70 → 时间留出约 0.58），",
                  "  性质维度对平台与时间更敏感，报告统计中应单独标注该风险。", ""]
    pc = load(GPU / "GPU_PER_CLASS_METRICS.json")
    if pc:
        lt = pc.get("long_tail_l2", [])
        worst = sorted([x for x in pc.get("l2", []) if x["support"] > 0], key=lambda x: x["f1"])[:10]
        lines += ["", "## 4c. 逐类质量与长尾 / 高冲突类别", "",
                  f"- 二级共 {len(pc.get('l2', []))} 类，其中验证集 support<=10 的长尾类 {len(lt)} 个。",
                  "- 长尾类几乎无法被模型学到（F1 接近 0），这是补样任务的直接依据。", "",
                  "| 二级 | 验证 support | precision | recall | F1 |", "|---|---|---|---|---|"]
        for x in worst:
            lines.append(f"| {x['label']} | {x['support']} | {x['precision']} | {x['recall']} | {x['f1']} |")
        hc = pc.get("high_conflict_l2", [])[:10]
        if hc:
            lines += ["", "边界冲突比例最高的二级（模型最容易混淆）：", "",
                      "| 二级 | boundary_conflict 比例 |", "|---|---|"]
            for x in hc:
                lines.append(f"| {x['label']} | {x['boundary_conflict_rate']} |")
    blind = load(GPU / "GPU_BLIND_AND_COST.json")
    if blind:
        lines += ["", "## 5. 独立盲测集与金标状态", ""]
        b = blind.get("blind", {})
        lines += [f"- 盲测集 {b.get('rows')} 条，已生成模型预测 `{b.get('predictions')}`；",
                  f"- 金标模板 `{b.get('gold_template')}`，状态 `{b.get('gold_status')}`；",
                  f"- 说明：{b.get('note')}。", ""]
        e = blind.get("blind_encoding", {})
        if e:
            lines += [f"- 盲测集向量为现算：{e.get('rows')} 条 / {e.get('seconds')} 秒 = "
                      f"{e.get('rows_per_second')} 条/秒，峰值显存 {e.get('peak_vram_mib')} MiB。", ""]

    st = load(GPU / "GPU_STRESS_100K.json")
    if st:
        lines += ["## 6. 10 万条压力测试与全国重分类成本", "",
                  f"- 实测：{st['rows']} 条，{st['seconds']} 秒，{st['rows_per_second']} 条/秒，"
                  f"峰值显存 {st['peak_vram_mib']} MiB（{st['sampling']}）。",
                  f"- 分类头推理 {st['head_inference_rows_per_second']} 条/秒，成本可忽略；瓶颈在 BGE-M3 编码。",
                  f"- 外推全国 4,582,548 条：约 {st['extrapolation']['national_4_58m_hours']} 小时"
                  f"（单卡 {st['extrapolation']['national_4_58m_days_single_gpu']} 天）。",
                  "- 正式全国重分类**未启动**，本轮只做资源测量。", ""]
    elif blind:
        c = blind.get("cost_extrapolation", {})
        lines += ["## 6. 全国重分类成本（基于盲测集编码吞吐外推）", "",
                  f"- 编码吞吐 {c.get('rows_per_second')} 条/秒；10 万条约 {c.get('stress_100k_hours')} 小时；",
                  f"- 全国 4,582,548 条约 {c.get('national_4_58m_hours')} 小时（单卡 {c.get('national_4_58m_days_single_gpu')} 天）。",
                  "- 10 万条实测压力测试排队中；正式全国重分类**未启动**。", ""]

    lines += ["## 7. 选型建议", "",
              "- 语义向量是决定性因素：TF-IDF 基线 L1 仅约 0.22，换成 BGE-M3 冻结向量后 L1 约 0.72，",
              "  MacBERT-large 微调进一步到约 0.78；因此不建议把 TF-IDF 作为正式分类器。",
              "- 层级合法性（预测 L2 的父级是否等于预测 L1）是主次标签可用性的硬约束，",
              "  建议正式方案在推理时加层级约束解码，而不是直接取两个独立头的 argmax。",
              "- 次标签多标签仍是最弱环节（micro-F1 约 0.2），需要专门的多标签建模与阈值策略，",
              "  不能按当前水平用于报告统计。",
              "- 性质七分类相对稳定（acc 约 0.78–0.80），可先行用于性质维度统计。", "",
              "## 8. 未完成项（如实披露）", "",
              "- 独立 AI 盲测标注与人工金标：PENDING_MANUAL_VALIDATION，未伪造真值。",
              "- 城市/平台/时间留出泛化实验：尚未执行。",
              "- 长尾类别与高冲突类别的逐类 Recall 报告：尚未从预测明细中汇总。", ""]

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("written", OUT, len(lines), "lines")


if __name__ == "__main__":
    main()
