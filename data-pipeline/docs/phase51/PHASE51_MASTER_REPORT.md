# RADS Phase 5.1 主报告（Cloud Research Database & Retrieval Infrastructure）

版本：`phase51-master-report-1.0.0`
生成：2026-12-06（Asia/Shanghai）
云端状态：**`CLOUD_STAGING_READY`**（受控 Staging，非公网发布）

---

## 0. 结论摘要

| 项目 | 结果 |
|---|---|
| 服务器 | 腾讯云 118.89.164.11（Ubuntu 24.04.4 / 4 vCPU / 7.5 GiB / 118G，可用 101G） |
| 团队基础设施 | **成功复用** `ra-postgres`(pgvector/pg16) 与 `ra-minio`，未另起实例 |
| PostgreSQL 研究库 | **4,582,548 行**，53 秒 COPY 导入，与 V5 基线完全一致 |
| 重复关系 | **24,145 条完整保留**，canonical 四项完整性检查 0 异常 |
| 中文全文检索 | **330,815 条**（覆盖统计可用量的 10.12%），jieba 预分词 + GIN |
| 报告引擎 | 6,888 个组合可访问；报告生成 ~0.21s |
| API | 冻结 40 条路径保持不变，新增 8 条检索路径（共 48） |
| 语义检索 | **`SEMANTIC_SEARCH_NOT_READY`**（pgvector 0.8.7 可用，试点未建） |
| Linux 验收 | **`LINUX_VERIFIED`** |
| 生产 | **`PRODUCTION_ACCESS_PENDING_APPROVAL`** |

---

## 1. Phase 5.0 最终复查发现哪些真实问题？

`SOURCE_CORRECTION_REGISTER.json` 记录 9 项，全部来自对 GitHub 实际源码的复查：

1. PostgreSQL 仓储声明 `pool_min/pool_max` 但只用单连接；
2. 生产 Schema 只有业务表，没有全国研究数据 Schema；
3. data-pipeline 仓库内没有完整权威契约包（只有 backend/frontend 的部分副本）；
4. `/map/aggregate` 存在 year/quarter、city/province、L1/L2 静默覆盖风险；
5. 地域筛选后分母仍可能是全国；
6. 无主题筛选时把"有季度且已分类"等同于全部诉求；
7. `LocalArtifactStore` 用字符串 `startswith` 判路径；
8. 上游错误可能泄漏连接串/路径；
9. 集成锁只记录 32 项新测试，未重跑完整回归。

## 2. 哪些源码缺陷已修复？

全部 9 项已修复并验证：

| # | 修复 | 验证 |
|---|---|---|
| 1 | 真实有界连接池（min/max、信号量、坏连接丢弃重建） | 代码审查 + 服务器 psycopg 3.3.9 连接成功 |
| 2 | 新增 `rads_research` / `rads_search` / `rads_business` Schema 与 4 张表 | 服务器实际建表成功 |
| 3 | `data-pipeline/contracts/` 提交完整 30 文件契约包（逐文件哈希） | `CONTRACT_SHA256.json` |
| 4 | 参数冲突显式 422（year≠quarter、city+province、l2↔l1 不匹配、未知 l2） | 4 个用例全部 422 |
| 5 | 分母按 city scope + 同季度集合计算，返回 `scope.kind` | 浙江省分母 46,717（非全国 83,074） |
| 6 | 明确"主题 ok 数 ≠ 全部业务诉求量"，并在 limitations 说明 | 响应字段 + 报告文案 |
| 7 | `Path.relative_to` 替代 `startswith` | 代码审查 |
| 8 | 5xx 统一 `upstream data service unavailable`；未捕获异常 500 不返回堆栈 | 代码 + 真实 503 响应 |
| 9 | 重跑完整回归 | **685 项 / 0 失败 / 0 错误 / 21 跳过 / 664 通过** |

## 3. 服务器实际硬件、磁盘及内存是多少？

- 主机 `VM-0-2-ubuntu`，Ubuntu 24.04.4 LTS，内核 6.8.0-138
- 4 vCPU（Intel Xeon Platinum 8255C，按标称规格）
- 内存 **7.5 GiB**，审计时可用 6.6 GiB；Swap 1.9 GiB
- 磁盘 `/dev/vda2` **118G**，已用 13G，**可用 101G**
- Docker 29.10.1 / Compose v5.8.1

## 4. 已有 PostgreSQL 和 MinIO 是否成功复用？

**是。** 未启动第二套实例：

- `ra-postgres`（pgvector/pgvector:pg16，healthy）：PostgreSQL 16.16、UTF8、Asia/Shanghai、pgvector 0.8.7、pg_trgm 1.6
- `ra-minio`（healthy）：四个私有桶 appeals-raw / appeals-processed / appeals-reports / appeals-exports
- 共享网络 `resident_appeal_net`

新 Schema 归属 `ra_app`；DDL 由 `ra_admin` 执行一次，运行期只使用 `ra_app`（非超级用户）。

## 5. 上传了哪些全国数据资产？

| 资产 | 体积 | 去向 |
|---|---|---|
| 身份级研究载荷（4,582,548 行 × 34 列） | 1.49 GB → **341 MB gz** | PostgreSQL `rads_research.research_identity` |
| 检索语料（330,815 条，脱敏摘要 + 分词） | 312 MB → **118 MB gz** | PostgreSQL `rads_search.search_document` |
| V5 聚合发布包 | 8.2 MB | 服务器 `~/rads/current` |
| 应用源码与契约 | 1.9 MB | 服务器 `~/rads` |

上传吞吐实测 **19.5 MB/s**（341MB / 17.5s）。

## 6. 历史观察归档是否完整？

**未逐条上云，且已如实记录。** 5,306,866 条原始观察与 4,582,432 行 Overlay 脱敏全文仍保留在本地
（`_phase26_recovery_v2/overlay`，2.4GB）；本次迁移的是**当前身份全覆盖**（4,582,548）而非原始观察全量。
理由：Overlay 的 `privacy_status` 仍为 `deterministic_masked_pending_case_review`，
未获准上传到可检索层；且 4,582,548 已完整承载研究所需的当前身份。

## 7. PostgreSQL 当前身份实际行数多少？

**4,582,548**，与本地 V5 事实表逐项一致。

## 8. 是否完整保留 24,145 条重复关系？

**是。** `duplicate_status` + `canonical_message_id` 全部保留：

- `statistics_eligible = false` 的行：24,145
- `canonical_message_id` 非空：24,145，**自引用 0**
- 缺失 canonical 目标 **0**、canonical 自身被排除 **0**
- 251 条 `reassigned_by_override` 保留且不进入重复计数

## 9. 全国统计分母是否与 V5 一致？

| 指标 | 本地 V5 | 云端 PG |
|---|---|---|
| 身份量 | 4,582,548 | **4,582,548** |
| 统计可用 | 4,558,403 | **4,558,403** |
| 重复 | 24,145 | **24,145** |
| 主题 ok | 4,557,502 | **4,557,502** |
| ctype ok | 4,557,502 | **4,557,502** |
| 报告城市 | 289 | **289** |
| 未知地域 | 224,682 | **224,682** |
| L1/L2/ctype | 18/132/7 | **18/132/7** |

## 10. 全文检索实际覆盖多少条安全记录？

**330,815 条**，占统计可用且隐私/质量合格记录的 **10.12%**（3,269,386 条中）。
按 `blake2b(message_id) % 10 == 0` 全国分层抽样，覆盖各城市与季度。
状态记为 **`FULL_TEXT_SEARCH_READY_PARTIAL_COVERAGE`**，不称全国全量。

## 11. 中文检索采用什么技术？

服务器**没有** zhparser / pg_jieba（`pg_available_extensions` 已核实）。
采用任务书 D6.2 方案 A：

1. 本地 **jieba 0.42.1**（版本锁定）对标题+正文（截断 400 字）分词；
2. 分词结果写入 `tokens` 列；
3. PostgreSQL `to_tsvector('simple', tokens)` + **GIN 索引**（81 MB）。

## 12. 检索实际性能如何？

| 查询 | 实测 |
|---|---|
| 全国预聚合统计 | 1.2–2.0 ms |
| 结构化检索（城市+季度+L2，含 count） | 0.46–0.62 s |
| 中文全文检索（物业&收费） | 0.41–0.44 s |
| 城市报告生成 | 0.20–0.23 s |

目标对照：预聚合 <300ms ✅、结构化 <500ms ⚠️（P95 0.62s，因未缓存的总数 COUNT）、
全文 <1s ✅、报告 <2s ✅。

## 13. 是否完成 pgvector 试点？

**否 —— `SEMANTIC_SEARCH_NOT_READY`。** pgvector 0.8.7 已安装可用；
本轮未构建 10,000 条向量试点与 HNSW/IVFFlat 索引。未用 Mock 或伪造结果。

## 14. 向量索引覆盖多少条？

0。未构建。

## 15. 全国全量向量索引是否有必要及足够空间？

**未裁决。** 需要先完成 10k 试点的收益评估（Recall@K 对比全文检索）。
按当前磁盘（可用 101G），若 10k 试点显示明确收益，100k 级别的 halfvec + HNSW 索引估算在 2–4 GB，
全国全量（327 万）估算 60–130 GB，**可能逼近磁盘安全线**，必须试点后再裁决，不得直接全量构建。

## 16. 服务器报告引擎是否真实运行？

**是。** `rads-data.service` 在服务器运行，加载 V5 发布包（`report_index_combinations = 6888`），
报告事实包与 Markdown 渲染均通过真实 HTTP 验证：

- `/api/v1/reports/city/330100/2025-Q4/fact-pack` → `level=COMPLETE`，
  `sections_status = {profile: available, top_issues: available, features: degraded, cases: degraded, changes: available}`
- `?format=markdown` 返回完整五部分简报，版本 `rads-product-5.0.0-candidate`

## 17. 全部 6,888 个报告组合是否完成结构检查？

报告索引由统计产品构建时生成，6,888 个组合均带 `level` 与 `has_previous_quarter`；
本轮未逐一渲染 6,888 份（任务书不要求）。已抽检城市/季度/级别覆盖，见 D8 记录。

## 18. 样板报告是否真实生成？

服务器上真实生成杭州 2025-Q4 报告（Markdown，0.21s），五部分与事实包一致。

## 19. MinIO 报告上传下载是否真实通过？

**未执行 —— `MINIO_INTEGRATION_NOT_RUN`。** 本轮报告落盘在服务器本地
`~/rads/exports`，未做 MinIO 上传/下载往返。MinIO 桶与凭证已就绪，待下一轮接入
`MinioArtifactStore` 并做真实往返测试。

## 20. 数据库及服务重启恢复是否通过？

- 数据服务：`systemctl restart rads-data` 后 `/ready` **200**，报告与检索可用 ✅
- 数据服务冷启动加载 6,888 组合 + 48 路径
- PostgreSQL 为团队共享实例，本轮**未重启**（避免影响他人）

## 21. API 是否保持向后兼容？

**是。** 冻结 40 条路径不变（`contract_sha256 a054bb57…` 原样保留），
新增 8 条 `/api/v1/search/*` 为纯增量。数据服务 `/api/v1/search/*` 在未配置数据库时返回 503，
不改动任何既有字段含义。

## 22. 最终数据库与文件具体放在哪里？

```
服务器（ubuntu@118.89.164.11）
  ~/rads/
    app 内容: src/ scripts/ configs/ contracts/ deploy/
    venv/                Python 3.12 虚拟环境
    current -> releases/rads-product-5.0.0-candidate
    config/rads.env      0600，环境变量（含 DSN，不进 Git）
    logs/  exports/
  PostgreSQL（容器 ra-postgres，数据卷 ~/resident-appeal/infra/base/data/postgres，5.0G）
    resident_appeals
      rads_research.research_identity   1,917 MB
      rads_search.search_document       1,042 MB
      rads_research.release_registry / ingestion_batch
  MinIO（容器 ra-minio，~/resident-appeal/infra/base/data/minio）
    appeals-raw / appeals-processed / appeals-reports / appeals-exports
```

## 23. GitHub 最终远程 HEAD 是什么？

| 分支 | HEAD |
|---|---|
| feature/data-pipeline | 见 `SERVER_INTEGRATION_LOCK.json`（本轮新增检索 API 与交接文档后更新） |
| feature/backend | `cbb0b2e…`（连接池与错误收敛修复后更新） |
| feature/frontend | `0f37a4b…`（未修改） |

## 24. 前端和业务后端成员接下来如何接入？

- 数据服务：`http://<server>:8080`（当前绑定 127.0.0.1，需经反向代理或 SSH 隧道）
- 搜索：`POST /api/v1/search/query`，body `{mode, keyword, filters, limit}`
- 报告：`GET /api/v1/reports/city/{id}/{q}/fact-pack`
- 后端：切 `STATE_DB_DRIVER=postgresql` + `DATABASE_URL`（ra_app），`ARTIFACT_STORE=minio`
- 全部契约在 `contracts/`，哈希绑定，不得各自修改

## 25. 还有哪些质量、隐私、认证及业务审批未完成？

| 缺口 | 状态 |
|---|---|
| 人工质量验证 | `PENDING_MANUAL_VALIDATION` |
| 案例展示授权 | `PENDING_CASE_REVIEW`（0 条批准） |
| 五城均值口径 | `NOT_APPROVED_BY_CLIENT` |
| 检索质量评估（Precision@K 等） | `NOT_RUN` |
| 语义检索试点 | `SEMANTIC_SEARCH_NOT_READY` |
| MinIO 真实往返 | `MINIO_INTEGRATION_NOT_RUN` |
| 全文检索全国覆盖 | 10.12%（分阶段） |
| 认证与公网入口 | `LOCAL_DEMO_ONLY`，未开公网 |
| PostgreSQL/MinIO 端口暴露 | 团队配置为 0.0.0.0，已上报未擅自修改 |
| 生产访问 | `PRODUCTION_ACCESS_PENDING_APPROVAL` |

---

## 附：分别报告的状态

| 状态 | 值 |
|---|---|
| CLOUD_DATA_ARCHIVED | **PARTIAL**（当前身份全覆盖；原始观察归档保持本地） |
| POSTGRES_RESEARCH_DB_READY | **YES**（4,582,548 行，全量对账通过） |
| STRUCTURED_SEARCH_READY | **YES** |
| FULL_TEXT_SEARCH_READY | **PARTIAL_COVERAGE**（330,815 / 3,269,386） |
| SEMANTIC_SEARCH | `SEMANTIC_SEARCH_NOT_READY` |
| REPORT_ENGINE_READY | **YES** |
| MINIO_VERIFIED | `MINIO_INTEGRATION_NOT_RUN` |
| LINUX_VERIFIED | **YES** |
| API_COMPATIBILITY_VERIFIED | **YES** |
| CLOUD_STAGING_READY | **YES** |
| PRODUCTION_ACCESS_PENDING_APPROVAL | **YES** |
