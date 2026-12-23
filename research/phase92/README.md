# Phase 9.2 真实语料扩展与六维城市画像补全（源码与复现说明）

基线分支：`research/phase9.1-data-quality`（线上 V5 `CITY-MASTER-V1-bdc5c5db79a7`）。
本目录只包含 Python 源码、测试与公开官方 URL 种子；不包含任何居民未脱敏文本、Parquet 数据文件或访问凭据。

**永久红线**：
- 前端永久冻结：不修改任何前端代码、页面、组件、路由、样式、静态资源，不构建/重启/部署 Web 容器；报告结构与渲染器 `renderer.py` 保持线上验收版不变（部署包不含 `code_overlay/renderer.py`）。
- 所有正式爬虫只在实验室 3090 Ti 服务器的**同一个 systemd 全局单实例采集器**内运行，禁止多进程并发；实际网络请求间隔 ≥12.5s。
- 不绕过验证码、登录限制、接口签名、WAF、robots 或 TLS 证书校验；不轮换 IP；被拒绝的来源停止尝试。
- 本阶段暂停 AI 批量标注、付费模型调用与模型训练；所有新增留言一律 `classification_status="PENDING_ANNOTATION"`、`statistics_eligible=False`，绝不混入正式分类统计、生产数据库或线上报告。
- 六维补全坚持官方口径、同年同范围配对、不虚构、不跨年错配；线上 `city_size_pop_wan` 与 `city_size_group_4` 完全不变，六维分组规则与线上共享 `grouping.py` 一致。

## 1. 实验室单实例全局采集器（四补丁链，零重启在线入队）

实验室活动文件：`/ssd/rads_phase91/deep_code/official_global_collector_lab.py`，由 systemd `rads-p91-official-collector.service` 托管（`User=ubuntu`、`enabled`、`Nice=15`）。

按顺序对 Phase 9.1 基线（本地副本 `official_global_collector_lab_baseline.py`）依次应用 4 个补丁脚本即可逐字节复现运行版（每个补丁脚本支持 `--check` 或生成独立输出文件，部署前均经 `compile()` 与离线自测）：

1. `apply_p92_collector_patch.py`：接入 `p92_message_collector.py` 留言扩展与 `p92_extra_regpop.py` 户籍预修饰语守卫；`MIN_INTERVAL_S=12.65`（12.5s 硬下限 + 0.15s 执行抖动裕量，`last_wire_wall` 持久化于 SQLite `meta`，跨重启仍守间隔）；HTTP 禁 Cookie/Authorization、请求后清 Cookie、`verify=True`、`max_retries=0`、手动限速跟随 GET 跳转（≤2 跳，POST 不自动跟随）；带优先级 5 分带轮转调度 `_next_task_row`。
2. `apply_canonical_patch.py`：URL 规范化（去 `#` fragment、去默认端口、对观测到 `301→https 200` 的主机做持久 `http→https` 升级），`done_canon_urls` 跳过已做等价 URL 并标记 `SKIPPED_CANONICAL_ALREADY_DONE`，杜绝 fragment 队列任务重复上线请求。
3. `apply_waf_guard_patch.py`：WAF 挑战参数识别（`COLLCC=`、`__jsl`、`acw_sc__v2` 等）在重定向或 robots/HTML 中出现即 `block_host` 24h 并抛 `HostBlockedNow` 绝不跟随；robots 返回 HTML 失败关闭；留言源遇 401/403/412/429/WAF/验证码/登录要求 JSON/列表 robots 禁止写 `msg_source_cfg.status='BLOCKED_REFUSED'` 持久封停并取消其全部 PENDING 任务（重启和 `host_block` 过期后均不再重试）。离线单测 `test_waf_guards_offline.py`。
4. `apply_stats_post_api_patch.py`：支持官方统计年鉴 `POST` JSON API 任务（如山西 `yearListData`），JSON/JS/XLSX/PDF/DOC/图片原文件落盘 `raw_json`/`raw_pdf`/`raw_xls`/`raw_img` 供离线核验；公报 HTML 提取修复省份表 16 城截断、`bulletin_article` 标题城市归属守卫（防误挂城市）和正文前部自动城市归属。

**在线队列维护零重启**：对 `queue` / `queue_city` / 优先级调整均通过短事务 SQLite WAL（`busy_timeout=30000`，以 `ubuntu` 身份提交保证属主不变）完成，采集器进程持续运行（本阶段 PID 未重启，`NRestarts=0`）。

## 2. 留言采集隔离、快照与离线归档挖掘

- **在线留言解析与状态机**：`p92_message_collector.py`（`jpaas`、`frontmail`、`igi`、`nanjing_443`、`gz12345` 等平台族解析器）。精确标签匹配提取标题/正文/回复/回复日期（绝不把“回复时间”当正文）；列表内联正文先行入库、详情在同一 `record_id` 原地补回复（绝不双计）；入库与详情两阶段均用清洗前文本算 `content_date_hash_v2` 对 4,582,548 条历史哈希索引（`historical_index_v2`）复核，命中即移出干净候选；`privacy_guard.redact_and_check` 脱敏且残留 PII 非 0 即隔离到 `PII_RESIDUAL_QUARANTINE`。计数器用 `msg_event_once` 保证增量刷新幂等。翻页重复摘要自动终止，已完成源每 6h 增量复查首页。
- **快照服务**：`p92_snapshot_exporter_service.py`（systemd `rads-p92-msg-snapshot-exporter.service`，`Nice=19`，零网络）每 600s 原子更新 `msg_snapshots/current` Parquet 发布目录并保留最近 12 个发布版。
- **本地未入库官方 Excel 挖掘**（807 个 `.xlsx`，原始 ~385.7 万行）：
  - `lab_xlsx_offline_dedupe_processor.py`（Pass 1）+ `lab_xlsx_offline_pass2_dates.py`（Pass 2 日期列别名与 8 位日期恢复；ID/编号列不映射文本/日期）。
  - `ShardWriter.close()` 先 `self.flush()` 再关 writer（修复早期尾批未刷盘 bug；所有旧输出非破坏性移入 quarantine 目录后全新重跑）。
  - `lab_offline_xlsx_clean_rerun_driver.py` 串行 `nice 15` 驱动，硬断言 `Parquet num_rows == 逐文件计数和`、`duplicate_cd_hashes == 0`、`非 PENDING_ANNOTATION == 0`、`statistics_eligible=True == 0`，写 `OFFLINE_CORPUS_FINAL_SUMMARY.json`（`reconciliation_pass=True`）。
  - `lab_consolidator_chain_watcher.py` → `lab_consolidate_p92_candidates.py`：合并离线干净 Parquet 与线上 `in_clean_candidates=1 AND in_historical=0` 记录，跨池去重输出各来源独立视图分区 Parquet、统一规范候选视图、全成员视图、跨源桥表、逐来源台账 CSV 及 `FINAL_CORPUS_MANIFEST.json`（含全量文本字段残留 PII 扫描、桥表方程与全部文件 SHA256）。

## 3. 六维画像补全与收敛守卫

- 来源类型（全部官方可核查 URL + 原文证据片段）：
  - 官方统计年鉴 PDF 文字层提取（如《绵阳统计年鉴2025》全市列，与公报/分县加总交叉核对；《重庆统计年鉴2024/2025》公安户籍表 3-1 与常住表 3-3 同年配对）。
  - 官方公报正文原图长图/正文 PNG 高清切片视觉核查（克孜勒苏 2025 公报 16/16 页全核查、汉中 2024 公报长图、太原 2024 公报原图并与省 API 交叉一致），人口口径取全市/全州，排除“不含铁门关”等受限范围。
  - 省级统计年鉴在线分市 JPG 表视觉核查 + **Python 双重算术校验**（如陕西 `4-7` 2025 公安户籍表每市满足 `男+女==户籍总人口` 且 `下辖全部县区加总==市汇总行` 双闭合；三产绝对值须与同年 GDP 满足闭合容差；抽样调查表/样本表绝不作户籍）。
  - 省级统计局官方在线年鉴 JSON POST 接口（山西 `yearListData` `id=10002` 三产返回、`10256` 常住、`10004` 人均 GDP，与 V5 非空值和公报原图交叉验证全市口径；排除 `avgs/maxs` 伪汇总行与全省 `geo=''` 行）。
  - 省统计局官网各市公报 HTML/PDF 正文（按正文 `20XX年XX市...公报` 标题归属城市，杜绝“栏目名标题/区县级附件冒充地级市”）。
- 收敛池构建 `p92_build_final_pool_v6.py`：与 V5 `combined_candidates_v5.csv` 基线比较，固定点循环运行 `assemble_master_values.py`（`amv.assemble`），凡导致任一 V5 已非空 master 值改变或覆盖率回退的候选行一律自动剔除，直至证明 **0 既有非空值改动、0 覆盖率回退、0 规模值/规模分组改动**（`population_m_pct` 只由同年同范围 `perm`/`reg` 自动配对计算，`year_basis` 不含 `bulletin_title_year` 保证户籍 `pair_caution` 不触发）。
- 缺失检索证据 `build_missing_evidence_and_108_table_p92.py`：基于 SQLite `backup()` 在线一致性快照（不锁库），按原生 V5 规则（`queue JOIN queue_city` 非 PENDING + Phase 9.0 `tasks` 快照合并）计算可比的 `checked_urls_count`，同时输出剔除留言接口与 WAF 页的严格统计类 URL 数 `checked_stat_official_urls_count_strict` 及原 108 条逐项去向对照表。
- 城市规模替代参考 `update_size_alt_reference_table_v6.py`：42 行独立对照表，线上 `city_size_pop_wan` 和 `city_size_group_4` 逐行断言 V5==V6 不变。

## 4. 生产部署三件套（数据-only 热更新、零容器重启）

`deploy/` 目录：

1. `p92_build_v6_payload.py --pool-csv <池CSV> --tag v6_final`：`amv.assemble` → `finalize_city_master`（线上共享 grouping + `verify_master` READY）→ `build_factpack` 与 `QUARTERS.json`（`parent_sha256` 绑定、`identity_rows==4,582,548` 不变）→ 全部基础与季度 `audit_periods` `all_pass` → 用与线上一致的 `renderer.py` 构建 19 期 PDF/DOCX/XLSX 预导出文件，写 `PAYLOAD_MANIFEST.json`。不包含 `code_overlay`。
2. `p92_upload_and_isolated_qa.py --payload-dir <dir>`：净包跨文件一致性 QA → tar.gz 流式上传腾讯云隔离目录 → 在 `--network none --rm` 隔离容器中（只读挂载线上 `renderer.py`、live data 镜像）运行 `phase9_api` 全部基础+季度渲染、`validate_report`、57 个二进制导出魔数、与 `city_quarter_index.parquet` 的六维地面真值对账。必须 `ISOLATED_QA_ALL_PASS == True`。
3. `p92_prod_hot_update_zero_restart.py --payload-dir <dir>`：更新前后核对 Web 容器 ID/镜像/启动时间与 `FRONTEND_FREEZE_BASELINE.json`、79 个静态文件 SHA256 map 与聚合指纹；全量备份 + `rollback.sh`；原子 `os.replace` 4 个数据文件（master CSV、rules、base factpack、`QUARTERS.json`）+ `renameat2(RENAME_EXCHANGE)` 交换 `artifacts/`；`taxonomy`/`renderer.py`/compose 不动。验证全部 6 个生产容器 ID/Image/StartedAt 前后完全一致（零重启零重建），并通过线上 `127.0.0.1:8082` 实测全部基础/季度报告、57 个二进制导出、文本/JSON 导出、城市画像接口及公网 HTTPS 鉴权/TLS。

## 5. 离线自测

```bash
python research/phase92/p92_selftest_offline.py
python research/phase92/test_waf_guards_offline.py
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 python -m pytest tests/test_phase9_verify_master.py -q
```
