# Phase 9.5：持续自动采集、多来源拓展与 Phase 9 最终收官

基线：`research/phase9.4-sustained-collection-data-quality`（`a334cba`）。本目录包含 Phase 9.5 已部署到 AutoDL 的采集器/调度/统一数据集/快照代码与纯离线单测。**不含任何凭据、居民未脱敏原文或语料 parquet；未调用 DeepSeek API，未启动批量标注或模型训练。**

## 运行与保护红线（全部实测执行）

- **AutoDL 全局唯一在线采集器**：仅 `p93-official-collector`（supervisord 管理，单实例 `GLOBAL_COLLECTOR.lock` 文件锁），单请求串行、相邻请求 START 间隔 `>=12.65s`（`MIN_INTERVAL_S=12.65` 未改），TLS `verify=True` 永不关闭。新来源探针、详情回填、前向增量、历史回填、回复刷新与候选来源发现全部经同一个 `queue` 调度执行，**没有任何额外独立网络爬虫进程**。
- **不绕过边界**：遇验证码、WAF、登录页、鉴权 JSON 拒绝或 `robots.txt` 不可达（fail-closed）立即停采并标记对应终态，不代理换 IP、不绕过签名/验证码。例如陇南官网 `robots.txt` TCP 不可达触发 fail-closed 未接入；部分候选 `robots` 拒绝记为 `REJECTED_BLOCKED_OR_WAF`。
- **腾讯云前端永久冻结与生产保护**：本轮未修改任何腾讯云前端源码/镜像/配置，未重启任何腾讯云容器。生产保持 `CITY-MASTER-V1-2f1ffdd041fe`（V8）与 `identity_rows=4,582,548`，同事 Web 容器 `83c19549…` 与静态指纹保持原样。
- **回复刷新冷却红线**：12h/48h 冷却策略与退避函数 `reply_cooldown_after_result` 未缩短、生产时间戳未篡改。首次刷新冷却基准用不可变 `first_saved_at`（而非被列表重采合并反复刷新的 `updated_at`），冷却自然到期后才入队 `msg_reply_refresh` 并做真实版本比较。

## 模块与核心工程改动

| 文件 | 说明 |
| --- | --- |
| `official_global_collector_lab.py` | 主采集器：256 MiB 有限大文件硬顶、`Content-Length` 与磁盘空间预检、`truncated` 跟踪、PDF 末 8KB `%%EOF` 完整性校验、不完整拒存 `SAVED_PDF_REJECTED_INCOMPLETE`、`.part` 原子写；**所有响应类型**统一 10 GiB 落盘磁盘下限；核心带宽（145/144/143）加权选择。纯函数抽到 `p95_collector_pure.py`。 |
| `p95_collector_pure.py` | 纯 stdlib 无导入副作用的 PDF 完整性检查、防饥饿加权函数（145 占 50%、144 占 25%、143 占 25%，6 步防饥饿保护）。 |
| `p95_message_adapters.py` | 配置驱动 `json_mapped` / `html_mapped` 解析与详情构造：显式 `field_map` 优先+默认键兜底、嵌套回复容器、点路径列表索引、JSON 列表自动发现、POST `detail_api` 与 `detail_url_template`、唯一内部身份键与列表合并一致性。 |
| `p92_message_collector.py` | 挂接 P95 适配器；GET `list_url` 自带 query 保留合并；`{PAGE}/{PAGE0}/{OFFSET}` 路径与查询替换；候选探针隔离（`CANDIDATE_PROBE` 在验收通过前不改源状态、不自动续翻页、详情抽样上限），`CANDIDATE_REJECTED` 直接停采；无 item 级详情 URL 时身份回退 `content_date_hash` 防塌缩（供后续进程生效）；详情优先补全有 `reply_date` 无正文记录。 |
| `p95_source_expansion.py` | 候选注册、策略预检、与既有源去重判定（排除已拒绝候选不误伤参数修正重试）、探针窗口供给、20s 周期离线验收 `tick`：真实清洁（正文>=4字+有效发布日期+非历史+过脱敏门禁）`>=3` 条才 `_enroll_candidate` 纳入 `PAGINATING` 后台调度；拒绝源回收 PENDING 任务并移除出活跃池。零网络 I/O。 |
| `p94_scheduler_core.py` | 前向游标 `p95_frontier_resume_cursor`：达每链 8 页上限（按本链 `start_page` 局部页数计）/网络失败/不确定零新增时保存有效续跑游标；`new_clean=0` 充分边界判定（须真空页/重复页或无跳页无 PII 的历史/在线已知重复页，`page_hist_dup` 真实页计数）；Band 145 深缓冲（390 详情/刷新 PENDING 池，使采集器 `cands[:400]` 100% 落在 145/144/143 核心带宽、host 均衡抽样不再偷抽 HOLD 池任务）+ 分层配额（候选详情探针、有回复日期缺正文 62%、其它清洁缺回复 8%、其余详情 FIFO 余量）；Band 143 时间片 25% 历史回填 / 75% stats+探针，显式 front 与探针 **FIFO 严格批次锁存**（当前批未跑完不注入下一批，防高 `host_done` 任务被持续插队）。 |
| `p94_unified_dataset.py` | 58 列 V2 精确规范、持久盘 `sys.path` 自举（独立 CLI `env -u PYTHONPATH` 可直接运行）、`flock` 防并发、`--mark-consumed` 消费确认 API/CLI、`get_unconsumed_batch_files` 未消费批次读取；**未消费批次永不按 500 上限删除**，仅已确认消费批次超 500 才滚动清理，增量台账超阈值切归档不丢行。 |
| `p94_sixdim_autoconverge.py` | 修复剔除键遗漏 `*_industry_value_yi` 与全局分位数切点漂移的最小贪心剔除；**强制终态重新评估并断言全部零回归硬门禁为 0**，拒绝把带违规的 master 误标为 `CONVERGED_ZERO_REGRESSION`。 |
| `p93_backup_service.py` | 6h 在线一致备份+恢复演练+同盘独立副本；新增跨文件系统备份副本（要求 `st_dev` 不同且目标盘 >=15 GiB，写 `/root/p95_cross_device_backup`：验证库 2 份+latest+代码配置 tar.gz，不含居民原始外发数据）；60s 内部看门狗。 |
| `p95_phase10_snapshot_builder.py` / `phase10_writeback_validator.py` | 纯离线不可变快照构建（只读权限+全文件哈希+根哈希+独立校验脚本）与 Phase 10 输入契约/纯 stdlib 回写校验器（18/158 层级、禁 T149/T022/T028、QC 前只允许 `AI_LABELED_PENDING_QC`）。 |

## 候选正式接入验收标准

候选先以 `CANDIDATE_PROBE` 入隔离探针队列；只有**真实获取到记录、通过标准化质量门禁（脱敏通过、非历史索引重复、正文清洗后 >=4 字、发布日期合法解析）且独立净增清洁记录 >=3 条**、并写入后台正式调度状态的来源才计为 `VERIFIED_ENROLLED`。重复入口、空列表、模拟数据、仅静态检查通过或仅凭候选网站均不计入。

## 离线测试（零网络、零外部 API）

```bash
export PYTHONPATH="<本目录绝对路径>:<rads_phase92_code含collection/phase9路径>:<data-pipeline/src路径>"
export NATIONAL_PRIVACY_RULES="<rads_phase92_code>/configs/privacy_rules.yaml"
python -s -B -X utf8 test_p95_adapters_offline.py
python -s -B -X utf8 test_p94_modules_offline.py
python -s -B -X utf8 test_p95_collector_and_retention.py
python -s -B -X utf8 test_p95_snapshot_and_phase10_offline.py
```

测试覆盖：JSON/HTML 适配器正反例、保山无冒号独立标签块提取、前向游标 8 页截断与恢复链局部页数上限、`new_clean=0` 边界充分性与跳页负测试、Band 143 窗口锁存/严格 FIFO 批次锁存、Band 145 深缓冲核心纯净与分层配额、12h/48h 冷却红线与时间戳零篡改、PDF 完整性与 256 MiB 有限硬顶常量、跨设备备份同设备拒绝负测试、未消费批次不删与台账无损归档、18/158 标签与回写校验器、快照批次 row-group 精确切片哈希一致。

## 仓库既有回归与自启恢复

- 本目录四套离线测试从仓库目录直接运行全部 PASS；仓库既有 `tests/` 在 `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1` 下运行结果为 **30 passed, 21 skipped, 0 failed**（`tests/test_services.py` 依赖 PulseWeave 环境未安装的 `sqlalchemy`，在收集阶段即不可导入，属基线环境差异，与本轮新增 `research/phase95/` 无关）。
- 开机自启链：`/etc/autodl.sh` 调用持久盘 `supervisor/start_p93_supervisor.sh`（本目录 `supervisor/start_p93_supervisor.sh` 为已部署版本），新增幂等 `/ssd` 符号链接自检兜底；保留原脚本对运维 STOP 标志的尊重。已现场非破坏性重跑验证幂等（采集器 PID 不变、6 服务全 RUNNING）。

## AutoDL 部署与回滚

- 线上代码目录：`/ssd/rads_phase91/deep_code/`（持久盘，与 `/root/autodl-tmp/p93_persistent/ssd` 同源）。
- 候选候选管理表：`p95_source_candidates`（在 `crawl_state.sqlite` 内）；状态汇总文件 `P95_SOURCE_EXPANSION_STATUS.json`（由零网络调度守护每 20s 写出）。
- 维护窗口代码备份与回滚脚本：`/root/autodl-tmp/p93_persistent/code_backups/pre_p95_20261223T151940Z/rollback.sh`（含 sha256 清单与备份原件，恢复原 9.4 采集器代码并优雅重启）。
