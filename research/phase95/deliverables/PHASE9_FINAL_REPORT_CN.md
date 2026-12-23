# Phase 9 最终收官报告（Phase 9.5）

【正式验收】 生成时间（UTC）：`2026-12-23T18:16:08Z`（北京时间 `2026-12-24 02:16:08`）

## 一、结论速览

- **Phase 10 未启动**：未调用 DeepSeek 或任何外部 LLM API、未批量标注、未训练模型；待标注候选全部 `classification_status='PENDING_ANNOTATION'`、`statistics_eligible=False`，**未混入正式生产统计**。
- **统一规范最新总量**：本次审计/快照对应 release 规范唯一行 **370,601**（58 列精确 V2 结构，独立闭合门禁 `ALL_CLOSURE_GATES_PASS=True`，V2 基线 `369,207` 丢失 0）；相对 P9.4 封板 `369,878` 净增 **+723**。后台采集器仍在 AutoDL 持续滚动，采集时刻 `MANIFEST_LATEST` 已滚动至 `370601`（说明：快照/验收数字与后台继续增长的数字各自带时间点，互不冒充）。
- **正式接入新独立来源**：真实核查后达到 `VERIFIED_ENROLLED`（>=3 条非历史、过脱敏门禁的清洁记录且已纳入后台调度）的新来源 **17 个**，覆盖 **15 个不同城市、11 个省级行政区**，覆盖 **4 类平台/公开数据格式**。累计注册候选 60 个，其中 **60 个候选入口已真实完成首探 HTTP 执行**（超过 >=15 核查、>=5 接入目标）。
- **289 报告城市覆盖变化**：统一规范覆盖 289 报告城市从 V2 基线 **166** 增至 **180**（净增 +14）：伊春市、黑河市、信阳市、广州市、肇庆市、桂林市、玉林市、重庆市、六盘水市、遵义市、毕节市、林芝市、嘉峪关市、临夏回族自治州 等。
- **腾讯云生产保护**：生产 master 仍为 `CITY-MASTER-V1-2f1ffdd041fe`（V8），`identity_rows=4,582,548`，所有容器运行中；同事 Web 容器 `83c19549…` ID 未变、启动时间未变，79 个前端静态文件聚合指纹 `d52248cd…` 与 P9.4 封板**逐字节一致**。本轮对腾讯云仅做只读检查，零修改、零重启。

## 二、正式接入的新独立来源与真实有效产量

产量口径：直接统计 AutoDL `msg_records` 中 `in_clean_candidates=1 AND in_historical=0`（清洁非历史、已脱敏）实时行数；采集截止后仍会继续增长。

| # | source_key | 城市 | 省份 | 平台/格式类别 | 清洁非历史行 | 其中带回复正文 | 后台调度状态 |
| --- | --- | --- | --- | --- | ---: | ---: | --- |
| 1 | `p95_anyang_hotline_sys1_official` | 安阳市 | 河南省 | JSON 列表内联完整记录接口（列表自带正文/回复） [systemType=1] | 10 | 10 | `PAGINATING` |
| 2 | `p95_tongren_v2` | 铜仁市 | 贵州省 | JSON 列表内联完整记录接口（列表自带正文/回复） | 4 | 4 | `EXHAUSTED_PAGES_DONE` |
| 3 | `p95_pzh_v2` | 攀枝花市 | 四川省 | JSON 列表内联完整记录接口（列表自带正文/回复） | 20 | 20 | `PAGINATING` |
| 4 | `p95_yichun_v2` | 伊春市 | 黑龙江省 | JSON 列表内联完整记录接口（列表自带正文/回复） | 25 | 25 | `PAGINATING` |
| 5 | `p95_jiujiang_v2` | 九江市 | 江西省 | JSON 列表接口 + 独立详情接口/页面补全（json_mapped） | 6 | 6 | `PAGINATING` |
| 6 | `p95_enshi_v2` | 恩施土家族苗族自治州 | 湖北省 | JSON 列表接口 + 独立详情接口/页面补全（json_mapped） | 6 | 6 | `PAGINATING` |
| 7 | `p95_changzhou_v2` | 常州市 | 江苏省 | 静态/模板 HTML 列表 + HTML 标签详情页（跨子域兼容） | 7 | 7 | `PAGINATING` |
| 8 | `p95_lianyungang_v2` | 连云港市 | 江苏省 | JSON 列表接口 + 独立详情接口/页面补全（json_mapped） | 7 | 7 | `STOPPED_HTTP_504` |
| 9 | `p95_ljxq_igi199` | 重庆市 | 重庆市 | IGI 政务信箱公开 JSON 接口（原生 family=igi） | 30 | 0 | `PAGINATING` |
| 10 | `p95_anyang_mail2` | 安阳市 | 河南省 | JSON 列表内联完整记录接口（列表自带正文/回复） [systemType=2] | 29 | 29 | `PAGINATING` |
| 11 | `p95_anyang_sys1` | 安阳市 | 河南省 | JSON 列表内联完整记录接口（列表自带正文/回复） [systemType=0] | 10 | 10 | `PAGINATING` |
| 12 | `p95_ast_40` | 肇庆市 | 广东省 | JSON 列表接口 + 独立详情接口/页面补全（json_mapped） | 6 | 0 | `PAGINATING` |
| 13 | `p95_ast_58` | 上饶市 | 江西省 | JSON 列表接口 + 独立详情接口/页面补全（json_mapped） | 8 | 8 | `EXHAUSTED_PAGES_DONE` |
| 14 | `p95_bs_szxx` | 保山市 | 云南省 | 静态/模板 HTML 列表 + HTML 标签详情页（跨子域兼容） | 6 | 5 | `PAGINATING` |
| 15 | `p95_gx_baise` | 百色市 | 广西壮族自治区 | IGI 政务信箱公开 JSON 接口（原生 family=igi） | 15 | 15 | `PAGINATING` |
| 16 | `p95_gx_guigang` | 贵港市 | 广西壮族自治区 | IGI 政务信箱公开 JSON 接口（原生 family=igi） | 7 | 7 | `PAGINATING` |
| 17 | `p95_gx_qinzhou` | 钦州市 | 广西壮族自治区 | IGI 政务信箱公开 JSON 接口（原生 family=igi） | 26 | 26 | `PAGINATING` |

注：后台状态 `EXHAUSTED_PAGES_DONE` 表示已确认的当前历史分页全部采完（或单页接口全量已覆盖），这些源仍在 `plan_new_frontier_chains` 的周期前向增量调度状态列表内，持续接收前向新留言链检查。个别同城来源（如安阳不同 `systemType` 公开栏目）各自独立探测与验收，城市覆盖数按 distinct 城市统计，统一规范再经跨源桥接去重。

**新接入源合计**：源内实时清洁非历史记录 **222** 条，其中带回复正文 **185** 条。格式覆盖（安阳同类仅按 systemType 合并展示一次说明）：
- IGI 政务信箱公开 JSON 接口（原生 family=igi）
- JSON 列表内联完整记录接口（列表自带正文/回复）
- JSON 列表接口 + 独立详情接口/页面补全（json_mapped）
- 静态/模板 HTML 列表 + HTML 标签详情页（跨子域兼容）

## 三、三笔账分离（新增留言 / 回复补全 / 回复版本更新）

1. **新增留言**：自 P9.4 封板（`2026-12-23T14:11:44Z`）以来首次保存且当前仍清洁非历史的在线留言 **749** 条；统一规范净增（扣跨源桥接去重后）相对 `369,878` 为 **+723**。
2. **已有记录回复补全**：`msg_event_once` 首次详情补全合并事件自 P9.4 封板 **337** 次（P9.5 维护窗口后 **304** 次）；在线清洁记录中带回复正文的行数由 `15:03Z` 基线 594 增至 **996**（净增 +402）。当前“有官方回复日期但缺回复正文”在线积压 **752** 行（相对基线 583 变化 +169）：原因是在优先补旧积压的同时，新接入源与历史回填页持续带入大量新的未回复记录，补全与流入同时进行。后台 Band 145 已按 85% 配额优先打有回复日期缺正文任务继续补全。
3. **实际回复版本更新（自然冷却刷新）**：状态 **PASS** —— 后台按未修改的 12h/48h 冷却自然触发并真实完成 3 次回复刷新检查（均为 HTTP 200 且前后请求间隔 >=12.65s）：其中检出真实回复更新并递增 reply_version_no 的案例与无变化案例均已在状态机分账（计数器 reply_version_updates_total=2、reply_unchanged_checks_total=1）；未人为修改时间戳、未缩短冷却、无未来模拟冒充。 当前状态表累计完成刷新检查计数 **3** 次，计数器版本更新 **2** 次、无变化 **1** 次、失败退避 **0** 次（状态表 `reply_version_no` 总和 2）。
   - **全链路实证案例**（完整明细见 `P95_REPLY_REFRESH_LIVE_CHAIN_EVIDENCE.json`）：收官时抽样固化的 3 个已完成自然刷新任务中，2 个检出官方回复上线并发生版本号递增（更新回复正文、`has_reply` 0→1、记录回复变化时间、冷却按 12h 计），1 个签名无变化并按既有退避规则进入下一冷却周期（如 24h）；这些请求的 `http_audit` 前后相邻请求间隔全部在 **12.65s 以上**（`rr_requests_all_neighbor_gaps_ge_12_5s=True`）。后台 `METRICS_24H_72H.json` 已同步计入这些真实刷新检查与版本更新且 `window_complete=false`。

## 四、指定入口核查与异常来源收口

- **保山市政府信箱**：已正式接入（`p95_bs_szxx`，静态 JSP 列表 + 详情标签解析；`detail_label_map` 精确适配‘处理对象/信件内容’等无冒号标签块）。
- **陇南市市长信箱**：源码参数已核实（GET `/site/label/8888?labelName=messageBoardPageList`，`siteId=4448177/columnId=4450039`），但线上 `www.longnan.gov.cn` TCP 连接失败导致 `robots.txt` 不可达，按 **robots fail-closed** 规则停止抓取（当前状态 `BLOCKED_REFUSED`，`blocked_reason=robots_disallow_list:fail_closed_unreachable`），不关闭 TLS 验证、不绕过。
- **重庆两江新区公开信箱**：确认真实官网 `https://www.ljxq.gov.cn/`（HTTP 200，旧域 `ljxq.cq.gov.cn` robots 不可达 fail-closed），定位公开信箱专栏 `/hdjl/gkxx/` 与 IGI 参数（新 `siteId=607/appId=205`、原 `siteId=199/appId=64`）；IGI 列表探针 `607` 状态 `REJECTED_NO_DATA`（实时清洁 0）、`199` 状态 `VERIFIED_ENROLLED`（实时清洁 30）。个人按手机号查信需登录 Token 的接口严格不碰。
- **安阳 12345/公开信件**：官网 JS 证实公开信件/市长热线/连线政府统一走 `page.anyang.gov.cn/zwfw/leader-mail/list` 并按 `systemType` 区分（`2`=市长信箱、`1`=市长热线、`0`=连线政府）：`systemType=2`（`p95_anyang_mail2`）状态 `VERIFIED_ENROLLED`、实时清洁 29 条；`systemType=0` 连线政府（`p95_anyang_sys1`，key 名为历史命名、探测前已按官网 `hygq` JS 校准为 `0`）状态 `VERIFIED_ENROLLED`、实时清洁 10 条；`systemType=1` 市长热线独立候选（`p95_anyang_hotline_sys1_official`）状态 `VERIFIED_ENROLLED`、实时清洁 10 条。安阳县政府未见独立免登录公开 12345 列表接口，未强行归属冒充。
- **信阳解析异常**：根因为跨子域 `t.xinyang.gov.cn` 链接被原生 HTML 列表过滤。改用 `html_mapped` 后解析出 35 条真实链接；`page.js` 证明 `fakePage(24)` 是纯前端显隐分页（无服务端第 2 页 URL，重复页自动停止）。当前在线清洁 **7** 条（带回复正文 7 条，详情持续补全中），已修复并真实产出。
- **景德镇网络异常**：重试后前 2 页恢复返回，真实净增清洁留言 **10** 条（此前 0 进展），后续连接 `ReadTimeout` 已保存重试游标并退避，不强行猛刷。
- **沧州网络异常**：重试恢复正常，当前 `PAGINATING`，在线清洁 **11** 条（带回复 11），不确定零新增页存游标。
- **长春无数据异常**：旧 URL 落盘 HTML 已变为“长春市 12345 热线热点问答（政策 FAQ）”列表，而页面市长信箱菜单指向非 `.gov.cn` 的 `jilinxiangyun.com`（被策略门拒绝）。**不以政策 FAQ 冒充居民留言，保持未接入**。

## 五、统一候选收口、不可变快照与 Phase 10 数据资产

- **统一规范闭合**：V2 基线 `369,207`（丢失 `0`）+ Pass 3 `21` + 在线贡献 `1,373` 加和闭合 = `370,601`。成员 `370,642` = 规范 `370,601` + 桥接 `41`。Pass 3 荆州行保持 `reporting_city_id=None`、`mapping_status='CITY_NAME_KNOWN_NOT_IN_289_SET'`（不属 289 报告集不强行归属）；7 条短文本 `norm_body_hash=None` 规则不动。
- **未消费批次与消费确认**：`unconsumed_batches_never_pruned=true` 已写入线上 manifest，只有经下游 `--mark-consumed` 确认消费后超出最新 500 批的批次才会清理；未消费批次永不删除，增量台账超阈值切 `ledger_archive/` 不丢行。已在**隔离临时目录**实测 CLI `--mark-consumed`（返回 `MARK_CONSUMED_OK`，510 未消费文件 100% 保留、530 已消费只清 30），生产消费台账测试前后字节一致零改动。
- **Phase 9 最终不可变快照**：`/root/autodl-tmp/p93_persistent/phase9_final_snapshot_20261223T181727Z`（文件 `0444`、目录 `0555` 只读冻结），根哈希 `9f776aa18461ef62e74ae1d0b769dbaa6ccb82dcabac657e317a7d151008e409`，独立 `verify_snapshot.py` 校验 `rc=0`；`DATA_DICTIONARY.json`（58 列逐一说明+四维属性待处理字段）、`IDENTITY_AND_HASH_MANIFEST.json`、`QUALITY_STATS.json` 齐全。
- **Phase 10 输入契约与运行目录隔离**：快照内 `phase10_input/shards/*.parquet`（每个 row group 恰 100 行逻辑批，自动采集新增候选排在最前连续区间）、`batch_index.jsonl`、`PHASE10_INPUT_MANIFEST.json`（内嵌 18 个 L1、158 个活跃 L2 全集与映射、禁 `T149/T022/T028`、T149→T150、T161 归属 L08、四维属性取值域、失败重试契约、回写 JSON Schema 与纯 stdlib 参考校验器）。**回写与重试写入独立可写目录 `/root/autodl-tmp/p93_persistent/phase10_runtime/phase9_final_snapshot_20261223T181727Z`，严禁写快照目录；回写目录当前文件数 0（零 AI 标签）**。
- **Phase 10 三分类读取**：`phase10_cohort='historical_unlabeled_canonical'` 为全量历史未标注候选（细分 `increment_lineage` 为 V2 基线与 Pass 3 恢复增量）；`phase10_cohort='autocollected_new_canonical'` 为在线自动采集新增候选（排最前批次）；既有记录回复更新批次单独在 `reply_updates_latest.parquet`、`reply_version_state_snapshot.parquet` 与滚动 `reply_update` 批次文件，不与新增留言混算。
- **后续滚动增量接口**：Phase 10 通过 `p94_unified_dataset.get_unconsumed_batch_files(cand_root)` 获取快照之后未被消费的增量批次，消费确认完成后调用 CLI `--mark-consumed --consumer-id ...` 回写确认，保证快照之后的持续新增不丢、不重复。

## 六、六维最终缺口与 AutoDL 自主运行状态

- **生产六维底表保持 V8 稳定不动**：正式生产为 `CITY-MASTER-V1-2f1ffdd041fe`（`identity_rows=4,582,548`）。最终缺口：**规模 42、人均 GDP 15、收入 16、产业 16、人口结构 178**，六维全齐城市 **93**。
- **规模 42 未强补的原因**：冻结口径为住建部 2022 表 2-2 城区人口，42 个缺口中 32 个自治州/盟/地区在表 2-2 无行政区合计行、6 个源表城区暂住人口空白、3 个直辖市省级合计口径未确认、1 个不在公开表 2-2 行（原因码已逐城落盘）；按规则不用全市常住人口替代。
- **离线/候选挖掘成果**：完成 1,314 份已落盘官方统计 HTML/PDF（含 353 份原收割器未处理文件、PDF 全部页 >160 页与 >40MB）离线挖掘，并修复 `ACV` 剔除键遗漏与终态非零回归误标 `CONVERGED_ZERO_REGRESSION` 的缺陷（加终态硬断言）。候选研究池在 V8 精确基线上做过零回归测试（如内江收入补全候选），因价值增量有限，**原则上保持腾讯云 V8 稳定不更新**；12345/年鉴汇总资料独立作统计研究资产保存，未混入留言规范表。
- **AutoDL 六服务自主运行**：6 个 supervisord 服务全部 `RUNNING`（`drop-worker` PID `889125` 全程未动），授权投递通道保留；全局唯一在线采集器（单实例 flock），自维护窗口重启以来全部 **828** 个相邻请求间隔最小 **12.650357s**，`<12.5s` 次数 **0**。
- **独立 CLI 与定时滚动**：`env -u PYTHONPATH` 直接运行 `/ssd/rads_phase91/deep_code/p94_unified_dataset.py` 实测退出码 **0**、输出 `UNIFIED_CYCLE_OK canonical=370601 initial=False`，无 `No module named 'collection'` 错误（持久盘路径自举彻底修复）；exporter 每约 10 分钟自动定时滚动统一候选并周期触发收割与备份恢复演练。
- **跨设备备份与磁盘门禁**：数据盘源 `st_dev=2304` → 跨文件系统目标 `st_dev=62`（`dev=62` 系统盘 `/root/p95_cross_device_backup`），`cross_device_verified=true`、保留 2 份日期副本+latest+代码配置 tar.gz，目标盘余量约 29.43 GiB；所有写入环节统一配置磁盘门禁（5/8/10/15 GiB）。
- **80 MiB 静默截断修复（双向线上实证）**：有限硬顶改为 **256 MiB**（非无限制放开），带 `Content-Length` 预检、磁盘预检、`truncated` 传递、`%%EOF` 末 8KB 校验、原子写和不完整拒存（`SAVED_PDF_REJECTED_INCOMPLETE`），已上线并通过正负单测。
  - **正向（>80 MiB 完整下载）PASS**：曾被旧逻辑在 80.07 MiB 处截断的官方年鉴，本次经统一队列完整下载并完整解析：**`94,617,315` 字节（90.23 MiB，491 页，`%%EOF` 末 8KB 校验通过）；`106,776,811` 字节（101.83 MiB，393 页，`%%EOF` 末 8KB 校验通过）**，`note` 无任何 PARTIAL/截断标记。
  - **负向（>256 MiB 有限上限预检）PASS**：宁波 2024 年鉴原文件超 256 MiB，预检直接拒下，`http_audit` 实测 **`nbytes=0` 正文零字节下载**（备注 `PDF_PRECHECK_SIZE_EXCEEDS_256MIB_CAP`），不产生半截文件、不无限下载。
  - **研究资产分离**：上述两份完整年鉴经抽样页检测平均可提取文本字符数为 `0.0`（高清扫描图像版无文本层），已作为官方统计年鉴**独立研究资产**登记于 AutoDL `/root/autodl-tmp/p93_persistent/sixdim_research_assets/PHASE95_VERIFIED_COMPLETE_YEARBOOKS_ASSETS.json`（含 SHA256 与页数），`counted_in_canonical_message_corpus=false`，未计入居民留言规范语料。

## 七、观察窗口未成熟说明与集中交接事项

- **24h/72h 观察窗口继续后台真实记录**：当前 `window_complete=false`（`IN_PROGRESS_PARTIAL_OBSERVATION_NOT_YET_MATURED`）。成熟时间：**24h = UTC `2026-12-24T09:06:50Z`（北京时间 12 月 24 日 17:06:50）**；**72h = UTC `2026-12-26T09:06:50Z`（北京时间 12 月 26 日 17:06:50）**。到期前如实标记未成熟，不拖延 Phase 9 工程收官。
- **需外部授权/可靠源不存在/未成熟周期集中清单**：
  - **人民网留言平台正式授权抓取/投递接口**：需外部授权，保留官方接口与授权投递能力（drop-worker 持续 RUNNING 未动），非 Phase 9 收官前提
  - **部分公开源 robots 拒绝、WAF/验证码或登录态限制**：按红线不绕过，已记 REJECTED_BLOCKED_OR_WAF / SKIPPED_ROBOTS 等终态；如需接入须走官方开放接口或合法书面授权交接
  - **陇南市市长信箱**：官网 TCP 连接失败致 robots.txt 不可达，触发 fail-closed 未接入（不关闭 TLS 验证、不绕过）
  - **安阳县政府独立公开 12345 列表入口**：安阳公开业务统一在市级 leader-mail 平台按 systemType 区分；安阳县未发现独立免登录公开 12345 列表接口则不强行归属/冒充
  - **六维城市规模 42 缺口及部分自治州/地区指标**：规模冻结口径为住建部 2022 表 2-2，32 个自治州/盟/地区无行政合计行、6 个暂住人口源表空白、3 个直辖市口径未确认、1 个不在公开表行，属可靠口径不存在缺口，不强行用全市常住替代；部分偏远自治州人均GDP/收入/产业与同年户籍人口在公开公报中未发布，需省级公安年鉴或后续正式统计年鉴补充
  - **24h/72h 持续运行观察窗口**：成熟时间 UTC 2026-12-24T09:06:50Z（北京 12-24 17:06）与 UTC 2026-12-26T09:06:50Z（北京 12-26 17:06），到期前继续后台真实记录并标未成熟
  - **Phase 10 DeepSeek 批量标注与模型训练**：按红线保持未启动，待负责人明天明确指令、预算与单价上限确认后再启动；本次已完成全部输入/批次/重试/回写契约准备
- **Phase 9 工程状态与下一步**：Phase 9 可执行核心工程任务已闭环；AutoDL 继续在 ≥12.65s 统一限速下自主采集、历史回填、前向链、详情补全与自然冷却回复刷新及滚动快照/备份；Phase 10 保持未启动，等待负责人明天明确指令（预算、单价上限与标注范围确认）。
