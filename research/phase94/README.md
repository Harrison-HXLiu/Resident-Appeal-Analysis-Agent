# Phase 9.4 持续采集与数据质量强化（AutoDL 唯一正式采集节点）

分支：`research/phase9.4-sustained-collection-data-quality`（基线 `research/phase9.3-autodl-persistent-collection` `ddef4dd`）。
范围边界：不修改前端源码/镜像/容器，不改标签体系、报告模板、产品接口和生产数据库结构；不做 DeepSeek 批量标注或模型训练；新增语料全部 `PENDING_ANNOTATION`、`statistics_eligible=False`，不写入腾讯云正式统计。实验室服务器已释放，不再安排任何采集或守护任务。

## 模块映射与线上运行关系
为保持线上 supervisord **六服务架构与程序名不变**，部分守护进程沿用 Phase 9.3 文件名，内容已升级为 Phase 9.4 实现（本目录文件与 AutoDL `/ssd/rads_phase91/deep_code/` 运行版本同源）：

- `p94_scheduler_core.py`：公平调度与前向增量核心（零网络 SQLite 状态机）。
  - 三个纯净 band：Band 145 回复刷新/详情补全、Band 144 新留言前向链、Band 143 每 120s 槽位在 `history_backfill` 与 `stats_material` 间纯净切换。
  - **窗口锁存（window-latched）**：窗口开启时纯类别铺入；同窗口内不替换仍在 PENDING 的成员，只在槽位耗尽时用本类未用任务补足，消除窗口边界秒降级导致的饥饿。
  - 统计窗口 `select_stats_band143` 独立于被覆写的 `queue.priority` 分级（`data_nav_index`/目标 `bulletin_index`/近年目标公报优先），canonical 已 DONE 与有效 `host_block` 预过滤；支持有界 `priority_front_urls` 白名单前排清空通道（默认空，≤8 槽，抓完自动恢复常规 T0）。
  - 回复刷新冷却（12h/48h 起、退避 cap、版本号 `reply_version_no` 与 `reply_sig` 变更检测）、边界停止的前向翻页链（`new_clean=0` 停止、单链最多 8 页）。
- `p93_reply_refresh_scheduler.py`：20–60s 零网络调度守护循环（`nice(19)`、STOP 文件与 SIGTERM 优雅退出），驱动上述核心。
- `p92_snapshot_exporter_service.py`：10 分钟零网络循环。保留原消息快照导出，并依次驱动：统一候选数据集 `UNI.run_cycle` → 六维官方公报离线提取 `HARV.run_harvest_cycle` → 六维候选自动收敛 `ACV.run_autoconverge_cycle`（各步独立 try/except 隔离）。
- `p94_unified_dataset.py`：锚定 Quality V2 `369,207` 规范 ID 不可变（丢失硬断言 0）+ Pass 3 最终核验增量（21 条）+ AutoDL 在线增量的跨池/跨源去重（`content_date_hash` 或 `norm_body_hash` 且 `post_date` ±7 天）。V2 原 58 列 schema，输出滚动 release、仅非空写入的增量批次（真新增规范与回复更新分离）与统一增量清单。基线输入在 AutoDL `/root/autodl-tmp/p93_persistent/candidate_asset_base/`（不可变）。
- `p94_stats_candidate_harvester.py`：AutoDL 落盘官方公报/人口抽样公报离线提取（零网络，`crawl_state.sqlite` 只读连接）。严格全名公报标题归属（防 `_XX市统计局` 后缀县公报与省级公报混入）、排除“不含/州直/市辖区/城镇常住/城镇户籍/抽样样本数”口径；人口变动抽样调查公报只取含“年末”的 `permanent_pop_wan`，绝不取户籍。独立小 SQLite 指纹去重累积，每轮输出最新已核验候选 JSON。
- `p94_sixdim_autoconverge.py`、`p94_sixdim_light_master.py`、`geo_standalone.py`：AutoDL 后台六维候选自动收敛。`light_master` 经本地验证与 `finalize_city_master.py` 产出完全相同的 `master_version` 与 CSV 文本；单调零回归门保证 12 数值列零回归零既有值变化、`city_size` 与 `city_size_group_4` 冻结。输入在 AutoDL `/root/autodl-tmp/p93_persistent/sixdim_engine/`（独立目录，不碰生产）。**仅生成候选底表，绝不自动写腾讯云**。
- `p93_run_status_reporter.py`：120s 状态与指标守护。写 `RUN_STATUS_DASHBOARD.json` 与 `METRICS_24H_72H.json`：城市覆盖三口径同源（289 内有效 `city_id`、含 289 外城市文本、映射分布），毫秒级 wall 时间戳与浮点间隔严格对应，`post_anchor_fix_intervals` 单列补丁后间隔，24h/72h 窗口未到成熟时刻一律 `window_complete=False`。
- `p93_backup_service.py`：6h SQLite 在线备份 + 真实恢复演练（临时目录打开跑 `integrity_check` 与表行数核对后清理）+ `/root/autodl-tmp/rads/backups_p94_independent/` 独立副本（保留最新 2 份）+ 磁盘低于 5GiB 拒写保护 + 60s 内部看门狗（5 分钟启动冷却、30 分钟重启冷却、尊重各服务 STOP 文件、不重启自身）。
- `apply_p94_pacing_anchor_patch.py`：限速锚点修复补丁。原 `_enforce_global_rate` 先设 `last_wire_wall` 再 `set_meta` 提交 SQLite，提交耗时波动把相邻 wall 起点间隔压到 `12.49963s`；补丁把 `set_meta` 移到设锚点之前。安装后单次优雅 SIGTERM 重启主采集器生效，审计历史不改写。
- `supervisor/`：与 AutoDL 当前运行一致的 `start_p93_supervisor.sh`（supervisord 已运行时也会检查并恢复 STOPPED/EXITED/FATAL 子服务）、`supervisord.conf`（六服务原配置未改）、`etc_autodl.sh`（开机自启钩子，内容未改）。

## 离线测试
零网络正负测试（在 `research/phase94` 目录下运行，需将含 `collection/phase9/hashes.py` 的代码根与 `data-pipeline/src` 放入 `PYTHONPATH`，并将 `NATIONAL_PRIVACY_RULES` 指向本地 `privacy_rules.yaml`）：
```
python -s -X utf8 test_p94_modules_offline.py
```
覆盖调度器冷却/版本/窗口锁存纯净切换/耗尽补充/host-cap 与前排清空、reporter 时间戳间隔与城市口径、备份恢复演练与看门狗、统一数据集锚定/去重/隔离/回复日期门禁/历史重叠拒绝、六维提取严格归属与人口抽样户籍禁取、自动收敛零回归门。

## 部署与热更新脚本
- `deploy/p94_build_v8_payload.py`：本地离线构建候选 master 与事实包（对比基线为 V7 master `CITY-MASTER-V1-d8b0f1dc349e`，含规模冻结与零回归断言）、报告全期审计、19 期预构建导出与清单。
- `deploy/p94_upload_and_isolated_qa.py`：跨文件一致性 QA 后上传腾讯云隔离 staging，用 `--network none --rm` 容器挂载线上只读 `renderer.py` 做隔离 QA。
- `deploy/p94_prod_hot_update_zero_restart.py`：仅纯数据热更新（`os.replace`/原子交换，不重启或重建任何容器，不改 `renderer.py`/compose/taxonomy/Web/镜像）。必须提供更新前现场抓取的 `--live-web-reference-json`（保护当前线上 Web 容器与静态文件）和当前线上数据文件 sha 作为竞态锁；自动写全量备份与 `rollback.sh`，完成后逐项核验 19 期报告、导出下载、城市画像接口与公网 HTTPS 401/TLS。
