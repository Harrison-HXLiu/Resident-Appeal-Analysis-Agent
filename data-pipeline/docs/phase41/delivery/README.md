# RADS Phase 4.1 候选交付目录

> 状态：**CANDIDATE_PENDING_APPROVAL / PENDING_MANUAL_VALIDATION**
> 本目录不自动批准正式发布；真实居民数据与模型权重不进入公开 GitHub。

## 1. 数据版本

| 资产 | 版本 |
|---|---|
| RC2 当前身份 | 4,582,548 |
| 观察基线 | 5,306,866 |
| 分类输入 | 4,582,432（有效文本 4,582,418） |
| taxonomy | `phase41-taxonomy-1.1.0`（18 L1 / 133 L2） |
| 分类候选 | `national-classification-v2-candidate` |
| 统计口径 | `STATISTICS_POLICY_V2.0.0` |
| 隐私规则 | `phase2-privacy-v0.2.2-candidate` |

## 2. 目录

```text
03_DELIVERY/RADS_PHASE41_CANDIDATE/
  README.md
  DATA_VERSIONS.json
  API_CONTRACT.md
  BACKEND_START.md
  MAP_READING.md
  STATISTICS_READING.md
  CITY_REPORT_ENTRY.md
  SYNTHETIC_EXAMPLES.json
  LOCAL_DATA_PATHS.md
  QUALITY_AND_APPROVAL.md
```

## 3. 本地真实数据位置

- 事实表：`_居民政治诉求分析AGENT/02_ACTIVE/phase41_semantic_quality/gate7/research_message_facts_v2.parquet`
- V2 预测：`.../gate8/national_classification_v2_candidate/predictions/`
- 统计产品：`.../gate9/statistics/`
- 地图数据：`.../gate9/map_data/`
- 城市简报：`.../gate9/city_reports/`
- 后端：`.../tools/gate10_backend_api.py`

真实数据移交使用团队授权的独立渠道，不在 GitHub 公开。

## 4. 审批与质量

- 分类为内部候选，未自动批准；
- 标签为 Qoder 同源教师 + 模型预测，不是人工真值；
- Gate 5 独立测试 200 条已冻结，但同源盲标，不能称人工准确率；
- 低置信度样本应拒识/复核；不得制造虚假 100% 覆盖；
- 详见 `QUALITY_AND_APPROVAL.md`。
