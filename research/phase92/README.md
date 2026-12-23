# Phase 9.2 真实语料扩展与六维画像补全（源码与部署说明）

基线分支：`research/phase9.1-data-quality`（V5 `CITY-MASTER-V1-bdc5c5db79a7`）。
**前端永久冻结**：本目录不包含也不修改任何前端代码、页面、组件、样式、路由或 Web 构建产物；报告结构与渲染器 `renderer.py` 保持验收版本不变。

## 1. 线上留言与六维共用单实例采集器

- 实验室运行文件：`/ssd/rads_phase91/deep_code/official_global_collector_lab.py`（systemd `rads-p91-official-collector.service`，`User=ubuntu`，开机自启）。
- 由 `official_global_collector_lab.py`（Phase 9.1 版本，本地基线保存在 `01_collection/official_global_collector_lab.py`）依次经 `apply_p92_collector_patch.py` 与 `apply_canonical_patch.py` 生成；留言处理与严格户籍补抽分别在 `p92_message_collector.py`、`p92_extra_regpop.py`。
- 硬约束：全进程仅 1 个实例（`fcntl.flock`），所有 HTTP（GET/POST/robots/手动跳转）共用同一全局限速计时器，最小间隔 **12.65s**（≥12.5s 下限 + 0.15s 执行抖动裕量）；`max_retries=0`、`verify=True`、`allow_redirects=False`（POST 不跟随 3xx）；每次请求后清空会话 Cookie；不发送 Cookie/Authorization。
- 合规与拒绝处理：robots 失败关闭（fail-closed）；401/403/412/429、WAF/验证码页、登录要求 JSON、列表 robots 禁止一律写入 `msg_source_cfg.status='BLOCKED_REFUSED'`（持久化，重启不失效）并取消其所有待抓任务；URL 规范化与 `http→https` 升级记忆消除重复请求和 301 空转。
- 留言候选隔离：所有新留言一律 `classification_status='PENDING_ANNOTATION'`、`statistics_eligible=False`，Phase2 `privacy_rules v0.2.2` 脱敏 + 残留正则隔离（隔离行 `in_clean_candidates=0` 不进干净候选）；列表正文先入库、详情按同一 `record_id` 原地补回复；若详情阶段复算 `content_date_hash` 命中历史索引（4,582,548 条 `historical_index_v2`），该行立即标记 `in_historical=1` 并移出干净候选。
- 增量与自动快照：`rads-p92-msg-snapshot-exporter.service`（`Nice=19`，零公网请求）每 10 分钟导出 Parquet 到 `/ssd/rads_phase91/online_crawl/msg_snapshots/releases/<ts>/` 并原子更新 `current` 软链；抓取完成源每 6 小时增量复查首页。

## 2. 离线本地未入库 Excel 挖掘与统一整合

- `lab_xlsx_offline_dedupe_processor.py`（第 1 轮，全量 807 个本地 `.xlsx`）与 `lab_xlsx_offline_pass2_dates.py`（第 2 轮日期列别名恢复）在实验室以 `nice(15)` 单进程运行，由 `lab_offline_xlsx_clean_rerun_driver.py` 串行驱动并做 **Parquet 元数据行数 == 逐文件计数**硬对账（修复 `ShardWriter.close()` 尾批未刷盘问题）。
- 完成后由 `lab_consolidator_chain_watcher.py` 自动触发 `lab_consolidate_p92_candidates.py`，合并“离线本地未入库 Excel”与“线上公开留言接口”两个来源的干净候选，做跨池跨平台 `content_date_hash` + `norm_body_hash`（±7 天）去重，输出：各来源独立视图（分区 Parquet）、统一规范候选视图（去重后）、全量成员视图、跨源去重桥表、逐来源台账 CSV、`FINAL_CORPUS_MANIFEST.json`（含全量文本字段残留 PII 扫描与全部文件 SHA256）。

## 3. 测试

```bash
python research/phase92/p92_selftest_offline.py
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 python -m pytest tests/test_phase9_verify_master.py -q
```

自测包含正/负测试：SQLite 与 Parquet 零未脱敏手机号落盘扫描、历史索引列表拦截与详情复核剔除、残留 PII 隔离、跨源去重保留来源视图且统一视图去重、401/403/WAF/登录/robots 永久封源后 0 请求、翻页重复自动终止、各平台解析器单元测试。
