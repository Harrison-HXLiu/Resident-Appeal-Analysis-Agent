# RADS Phase 8.1 — Cloud Research Code (AutoDL)

本目录只包含代码、冻结 taxonomy 与聚合统计，不包含居民原文、标注记录、模型权重、连接凭据或运行日志。

## 关键文件

- `build_taxonomy_v01.py`：从甲方《居民政策诉求主题标签体系 V0.1.xlsx》生成 18 一级 / 158 二级冻结体系、Codebook、边界规则与 V4/V2.1→V0.1 Crosswalk。
- `prepare_upload_datasets.py`：在本地生成隐私最小化的 AutoDL 研究数据包（手机号/证件/邮箱/银行卡等遮蔽；100,028 全国样本 + 4,794 条可继承教师主标签 + 3,403 条复核队列），并做残余 PII 审计。
- `check_model_artifact.py`：Qwen3.5-9B 工件/Tokenizer 健康检查（防 UNK 退化/常量预测）与可选文本前向冒烟。
- `train_sft_lora.py`：BF16 LoRA SFT（标签掩码、非有限损失守卫、梯度裁剪、跳过计数、检查点保存/恢复、显存与吞吐记录）。
- `eval_sft.py`：非思考模式贪心生成、结构解析、层级合法率、L1/L2 Accuracy/Macro-F1 与次要议题指标。
- `jobctl.py`：AutoDL 等价 tmux 的分离式任务管理（submit/status/logs，PID+日志+rc 状态）。
- `bench_infer.py`：真实样本批量推理基准（预处理/生成/写盘分段计时，GPU 利用率/功耗/温度/峰值显存采样）。
- `hidden_head_route.py`：同基座第二条技术路线对照（冻结 Qwen3.5-9B 文本隐藏状态 + L1/L2 层级头 + 次要议题多标签头）。
- `build_empirical_sample.py` / `audit_response_efficiency.py` / `build_attribute_sample.py`：五项实证抽样、回应效率确定性审计、1,200 条属性候选样本构建（仅本地运行，输出受控）。
- `taxonomy_v01/`：冻结的 taxonomy、Codebook、Crosswalk 与聚合复用评估。
- `ops/download_model.py`：Qwen3.5-9B 分片续传下载器（ModelScope 字节 + HF LFS SHA-256 校验；非 LFS 小文件走 hf-mirror）。

## 远程约定（AutoDL）

- 根目录：`/root/autodl-tmp/rads`；环境：`source /root/rads_env.sh`；解释器：`/root/autodl-tmp/rads/venv/bin/python`。
- 模型单份缓存：`/root/autodl-tmp/rads/models/Qwen3.5-9B`（HF revision `c202236235762e1c871ad0ccb60c8ee5ba337b9a`，Apache-2.0）。
- 数据包：`/root/autodl-tmp/rads/datasets/phase81/`（仅脱敏研究字段）。
- 输出与适配器：`/root/autodl-tmp/rads/{checkpoints,outputs,logs,control}`。
- 安全红线：系统盘可用 ≥5 GiB，数据盘可用 ≥8 GiB；不保存多份基座/合并权重/量化副本；不关闭/释放实例。
- 不在仓库、交付、日志中写入凭据；SSH 入口仅通过受保护的本机凭据文件（工作区外，不写入仓库/日志/交付）与 `autodlssh.sh`。
