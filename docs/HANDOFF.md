# 新会话接手 · 全国居民政策诉求研究平台

目标是让研究人员从居民留言中判断城市诉求结构、地方特色与跨期变化。平台工程与数据研究并行。保留原界面，优先最小改动。数据同事负责采集、标签验证、批量分类和发布包；不要自行重跑或改变分类。数据库结构、核心架构、研究统计口径有重大变化时先提方案，确认后实施。

## 先找对分支

仓库 `Harrison-HXLiu/Resident-Appeal-Analysis-Agent`。上次交接前，开发分支 `feature/platform-ui-v9` 与协作分支 `research/phase82-delivery-integration` 同在业务提交 `a5a3e31`，工作区干净。文档提交会在其后。默认 main 是旧单城 Demo，不要据此继续全国平台。新机可直接检出开发分支。

```bash
git clone -b feature/platform-ui-v9 https://github.com/Harrison-HXLiu/Resident-Appeal-Analysis-Agent.git
cd Resident-Appeal-Analysis-Agent
git fetch origin
git status -sb
git log -1 --oneline
git log --oneline --left-right HEAD...origin/research/phase82-delivery-integration
```

旧设备用了稀疏检出；根目录部分采集脚本可能只在完整仓库可见。不要用旧目录覆盖同事代码。协作前比较双方差异，避免强推。

## 新机启动

按 [运行手册](../backend/RUNBOOK.md) 恢复。代码之外还需获授权的统计发布包；模型配置、检索索引、运行状态与缓存另行准备。上次本地用 5.0 候选包，未确认生产现状。数据服务 18320 → 业务后端 18321 → Vite 5173。根 `app/` 和根 requirements.txt 属于旧版。先验证版本、就绪与已有页面，不要为启动应用重跑分类或生成全国数据。

## 当前可用

- Vue 地图、城市列表、数据说明。城市简报 `/report/370200/2025-ALL` 和 `/report/370200/2025-Q1`。全年是季度选择中的选项。01 六维画像，02 十大事项，03 特色，04 声音，05 变化，06 综合研判。
- 03 季度沿用原参照，全年用含本市的全国合并留言；不擅自统一。04 原声与统计摘要分开，原文不交给模型。06 预生成，完整正文配独立证据编号。两份青岛样例经过人工反馈修订，不能代表所有城市首轮效果。
- `/search` 是“报告生成”。空白默认 2017—2025 年全国报告；可提专题。浏览城市小结只读缓存，专题请求可能收费。未做全国批量预生成或本轮生产部署。

## 下一步

先确认新设备能恢复发布包与缓存，再同数据同事核对最新交付、标签版本、城市画像和部署版本。报告质量评估、独立提示词管理及采集定时接入均待确认。不要直接开始全量生成。

按任务阅读 [进度和待办](PROJECT_STATUS.md)、[架构与路径](../ARCHITECTURE.md)、[统计决策与已弃方案](PLATFORM_REPORTS.md)。旧采集交接移至 [历史附录](integration/PHASE80_HANDOFF.md)。只记录必要技术事实，勿写入凭证、个人信息或生产数据。
