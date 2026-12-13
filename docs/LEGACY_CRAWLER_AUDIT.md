# 旧爬虫代码静态审计（Phase 8.0）

审计时间：2026-12-13
对象：`E:/居民政治诉求分析AGENT/data/地方政府留言项目爬虫程序`
方式：纯静态 AST/文本审计；**未导入、未执行任何历史脚本，未联网**。
输出：`legacy_crawler_audit.json`、`legacy_crawler_files.csv`（逐文件行数、函数数、依赖、风险标记）。

## 1. 规模与构成

- Python 文件：489 个，合计 78,517 行。
- 主要依赖：requests / urllib / selenium / pandas / openpyxl / bs4 / lxml；未发现对项目内其他模块的深度耦合，旧脚本基本是“单文件爬虫”。
- 目录按城市/平台批次组织（直辖市、副省级省会、普通省会、第四/五批等）。

## 2. 安全发现（文件计数）

| 风险 | 文件数 | 说明 |
|---|---|---|
| 关闭 TLS 校验（`verify=False` / 未校验上下文） | 39 | 旧代码普遍直接关闭证书校验；新框架强制 TLS。 |
| 代理/换 IP 引用 | 19 | 与新政策冲突；新框架禁止代理轮换。 |
| 硬编码口令/token/cookie 形态 | 3 | 已记录路径；不含在交付中。 |
| 验证码/打码引用 | 1 | 新框架禁止绕过验证码。 |
| 断点/续采逻辑 | 143 | 旧实现为本地 JSONL/文件偏移，语义与 Phase-8 checkpoint 不同。 |
| 限速/sleep 逻辑 | 335 | 旧实现多为固定 sleep，非统一限速器。 |

结论：旧代码**只能作为字段映射、分页语义与证据来源复用**；其传输层（TLS 关闭、代理、验证码、固定 sleep）全部淘汰。Phase-8 `collection/transport.py` 是唯一可联网传输层（TLS 强制、robots 检查、401/403 立即熔断、429 熔断、5xx 有界重试、大小/类型上限），且默认未启用。

## 3. 十个候选适配器的复用判定

南京、广州、成都、杭州、武汉、深圳、济南、厦门、乌鲁木齐、银川 10 个候选适配器沿用 `configs/adapters.yaml`，全部 `AUTHORIZATION_REQUIRED`。静态结构检查（旧代码存在、声明函数、HTTP 证据、分页证据、字段映射）10/10 通过；授权证据 10/10 为空。

| 城市 | 旧代码证据 | 复用内容 | 当前状态 |
|---|---|---|---|
| 南京 | 有，含稳定信访件编号 | 字段映射、年份分页语义 | BLOCKED |
| 广州 | 有，列表+详情 HTML | 字段映射、分页 | BLOCKED |
| 成都 | 有，Cookie 依赖 | 字段映射 | BLOCKED |
| 杭州 | 有，签名 JSON | 字段映射 | BLOCKED |
| 武汉 | 有，HTML 列表 | 字段映射 | BLOCKED |
| 深圳 | 有，浏览器渲染 | 字段映射 | BLOCKED |
| 济南 | 有，JPAAS 网关 | 字段映射 | BLOCKED |
| 厦门 | 有，OAuth+加密网关 | 字段映射 | BLOCKED |
| 乌鲁木齐 | 有，REST 邮箱 | 字段映射 | BLOCKED |
| 银川 | 有，CNS REST（用户上下文） | 字段映射 | BLOCKED |

静态检查通过≠可访问≠已授权；`validate-candidates` 会同时输出 `static_checks_pass=10` 与 `blocked=10`。

## 4. 授权证据核查

对项目根目录按“授权/同意/合同/协议/authorization/consent/license”文件名扫描，仅命中 2 个文件：
- `90_ARCHIVE/PHASE_026_Quality_Closure/logs/stage3_authorization_contract.json`
- `_phase26_recovery_v2/overlay/rads_phase2_overlay_v2/resume_authorization.json`

二者均为 Phase 2.6 内部质量流程的授权恢复契约，**不是数据源采集授权**。结论：**未发现任何平台的书面采集授权**；十个适配器与 114 个候选来源保持 BLOCKED。

## 5. 处置

- 旧脚本目录保持原样，不纳入 Git、不复制进交付包。
- 新框架 `collection/adapters.py` 保留十类结构类，仅用于授权后的受控接入；`legacy_crawler_import_allowed=false`。
- 审计明细见交付包 `01_LEGACY_CRAWLER_AUDIT` 与 `runtime/legacy_audit/`。
