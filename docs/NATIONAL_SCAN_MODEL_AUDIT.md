# 全国候选扫描模型版本审计（Phase 8.0）

审计时间：2026-12-13。对象：`/ssd/cty/l8/national_scan`（20 分片，1,995,671 行，2026-12-13 15:08–18:31 完成）。

## 1. 版本结论

| 项 | 证据 | 结论 |
|---|---|---|
| 运行脚本 | `/ssd/cty/l8/cascade_scan.py`（mtime 12:56，早于扫描） | 唯一扫描入口 |
| stage1 | `MB=/ssd/cty/l8/macbert_v4_r1` | MacBERT v4_r1 |
| stage2 | `PeftModel.from_pretrained(..., /ssd/cty/l8/ckpt_QWEN4B_V4B/adapter_e2)`、`heads_e2.pt` | **旧版 QWEN4B_V4B（NaN 修复前）** |
| 修复版是否参与 | `ckpt_QWEN4B_FIXED` 存在但扫描脚本未引用 | 未参与 |

**判定：20 个分片是统一的“旧模型发布”（QWEN4B_V4B），不是修复版。** 任何续扫/补扫都不得把 `QWEN4B_FIXED` 的预测写入该目录或与之合并统计。若需修复版全国结果，必须新建独立发布目录（如 `national_scan_fixed`）、新 Manifest 与全量重扫。

> 说明：本地 `04_datasets/scan/NATIONAL_SCAN_MANIFEST.json` 是早期 50K stage1 扫描（BAAI/bge-base-zh-v1.5，20×2,500），不是这 199 万行发布。

## 2. MacBERT 工件缺陷与修复（已恢复复用）

- `macbert_v4_r1/encoder` 目录只有 `config.json` 与 `model.safetensors`（1.3GB），**缺少 tokenizer 文件**。
- 复现：`AutoTokenizer.from_pretrained(MB+"/encoder")` 退化为默认 `BertTokenizer`，`tokenize("举报企业夜间偷排污水")` 输出 10 个 `[UNK]`；32 条多样文本全部预测 c17（置信度≈0.89）。
- 影响：该工件按现有方式加载时 stage1 退化。**不得直接用于 Phase-8 分类**；需模型负责人补回 tokenizer 文件或重新导出工件（本工程不重训）。
- 修复（未重训）：新建 `/ssd/cty/l8/macbert_v4_r1_tokfix`，从缓存 `hfl/chinese-macbert-large` 快照复制 tokenizer 四件套，权重软链原工件；原工件不动。
- 验证：同一 32 条文本由 32/32 恒 c17 → **16 个不同 L1（c01..c17）**，logit std 2.89。
- 处置：MacBERT 可经 tokfix 目录复用；但**既有 199 万扫描使用旧目录 + 旧 4B**，不得作为有效分布或续扫基础，须全量重扫到新目录。Phase-8 分类钩子仍默认关闭。

## 3. 对 Phase-8 的约束

1. 已有 199 万候选扫描标记 `OLD_MODEL_RELEASE`，不续写、不混版、不作修复版效果依据。
2. 服务器 GPU 兼容测试只做隔离的 16 条合成文本，不产出正式分类，不写回扫描目录。
3. 若负责人批准重扫：先修复 MacBERT tokenizer 工件，再以 `QWEN4B_FIXED` 全量重扫到新目录，并在 Manifest 写明模型标签、统计范围与权限。

证据：`runtime/scan_audit/SCAN_MODEL_AUDIT_FINAL.json`、`runtime/server_test/`、`/ssd/cty/l8/PHASE8_COMPAT_CLASSIFY.json`。
