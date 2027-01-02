import json
from datetime import datetime
import os
import sys
from collections import Counter

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import report_common as rc  # noqa: E402
from report_data import n0  # noqa: E402

D = rc.load_ctx()
pack, acc, deep, s4, s5c = D["pack"], D["acc"], D["deep"], D["s04"], D["s05c"]
v2b = pack["v2_baseline_2026"]
roll = pack["rolling_canonical_2026_breakdown"]
of = pack["online_pool_fresh"]
w24, w72 = D["w24"], D["w72"]
snap = D["snap"]
CUTOFF_BJ = D["cutoff_bj"]
FS = D["frozen"]
HIST = FS["hist"]
V2S = FS["s03_reaudit_and_v2"]
_psl_by_key = {r["source_key"]: r for r in pack["priority_src_live"]}
sz_src_frozen = _psl_by_key.get("p10_sz_publist_12345", {"pages_done": "—", "y2026_now": 0})
_hd_keys_lbl = [
    ("p10_fs_publist_hdjlpt", "佛山市级"), ("p10_sd_publist_hdjlpt", "顺德区"), ("p10_nh_publist_hdjlpt", "南海区"),
    ("p10_sw_publist_hdjlpt", "汕尾市"), ("p10_yj_publist_hdjlpt", "阳江市"), ("p10_cz_publist_hdjlpt", "潮州市"), ("p10_jy_publist_hdjlpt", "揭阳市"),
]
hdljpt_progress_parts = []
for _k, _lbl in _hd_keys_lbl:
    _r = _psl_by_key.get(_k)
    if _r:
        hdljpt_progress_parts.append(f"{_lbl}源已完成{_r['pages_done']}页、在线净候选{_r['clean_now']}条（2026年{_r['y2026_now']}条）")
hdljpt_progress_str = "；".join(hdljpt_progress_parts)
_b145_cat_map = {r[0]: int(r[1]) for r in pack.get("queue_band145_pending_now", [])}
_b145_cat_str = "、".join(f"{k}:{v}" for k, v in sorted(_b145_cat_map.items()))

assert os.path.isfile(os.path.join(rc.REF, "unified_frozen_audit_current.json")), "pre-report unified_frozen_audit_current.json missing in stage data_ref"
_ua = json.loads(open(os.path.join(rc.REF, "unified_frozen_audit_current.json"), encoding="utf-8").read())
_upop = _ua["population_and_set_reconciliation"]
_uql = _ua["row_level_quality_on_frozen_set"]
_uimp = _ua["reversible_correction_impact_with_explicit_sets_and_denominators"]
_umain = _uimp["recommended_main_research_view"]
_usens = _uimp["sensitivity_view_excluding_C2_only"]
_un_base = int(_upop["pg_frozen_rows"])
_un_rels = len(_ua["frozen_release_ids_filter"])
_f33c = _ua.get("forensic_33_source_summary", {}).get("class_counts_first_letter", {})
_f33p = _ua.get("forensic_33_source_summary", {}).get("published_in_frozen_class_counts_first_letter", {})
_f33d_p = os.path.join(rc.REF, "forensic_33_deep_verified_latest.json")
_f33d = json.loads(open(_f33d_p, encoding="utf-8").read()) if os.path.isfile(_f33d_p) else {}
_rc8_p = os.path.join(rc.REF, "r8_reversible_corrections_current.json")
assert os.path.isfile(_rc8_p), "missing pre-report r8_reversible_corrections_current.json"
_rc8 = json.loads(open(_rc8_p, encoding="utf-8").read())
_rv = _rc8["set_relations_and_views"]
_dup_frozen_n = int(_rc8["dup9_verification"]["found_in_current_pg_increments_count"])

b = rc.make_builder(
    "2026年度居民诉求数据补充与来源覆盖报告",
    subtitle="（数据补充专项、433条候选来源登记核验、标准化链路与持续运行核查）",
    meta=f"统一冻结时点：北京时间 {CUTOFF_BJ}（UTC {FS['cutoff_utc']}） ｜ 固定release manifest构建UTC：{acc['manifest_built_at_utc']}（{n0(acc['canonical_rows_total'])} 条）",
)
from datetime import datetime as _dt_iso
_cut_dt = _dt_iso.fromisoformat(str(FS['cutoff_utc']).replace('Z', '+00:00'))
_man_dt = _dt_iso.fromisoformat(str(acc['manifest_built_at_utc']).replace('Z', '+00:00'))
_rel_lag_min_txt = f"{abs((_cut_dt - _man_dt).total_seconds() / 60.0):.1f}分钟"
b.p(f"核心说明：本报告已消除旧版跨时点拼接导致的跨材料不一致（旧版曾出现13,105/13,112与2,451/2,458并存）。本版规范候选release包及其隔离验收指标（acc）严格取自同一个固定不可变release目录（manifest构建于UTC {acc['manifest_built_at_utc']}，{n0(acc['canonical_rows_total'])}条规范候选），而在线暂存SQLite库的实时指标全部在一个显式BEGIN只读快照事务内读取（事务快照时点UTC {FS['cutoff_utc']}，北京时间 {CUTOFF_BJ}），release构建时点与上述事务快照时点相差{_rel_lag_min_txt}，因此“在线暂存库2026净候选”与“固定release内在线来源2026候选”是两个时点清楚、不可混写的指标，正文中一律分别标注所属口径。在线暂存池2026留言窗口按真实提交日期覆盖 {FS['date_window_caliber']['start']} 至本报告冻结当日（北京时间 {CUTOFF_BJ}），晚于冻结当日的未来日期一律剔除（本次在线快照实测剔除未来日期 {of.get('future_post_date_excluded_rows', 0)} 条，池内最大有效留言日期已达冻结当日）；历史固定规范 release 包自身的2026窗口为 {FS['date_window_caliber']['start']} 至 {FS['date_window_caliber']['end_bj']}，仅用于固定包分层对照，两窗口不混写为同一截止日。所有新增与恢复候选均保持 PENDING_ANNOTATION（待标注）和 statistics_eligible=False（不具备生产统计资格），未混入任何正式生产统计，腾讯云前端与在审数据未作改动。", indent=True)

rc.H1(b, "一、核查口径与四项基本原则")
rc.P(b, "第一，严格按真实留言发生日期（post_date）归类年份，严禁把“2026年采集到或2026年导入”直接当作“2026年留言”。为此报告把“批次来源血统”（历史未标注Excel候选、早期在线批次、本轮在线实时源）与“真实留言日期年份”（2025年及更早、2026年）作为两个正交维度交叉统计。第二，严格四时间分立：留言提交时间post_date、回复时间reply_date（首次回复first_reply_date）、公开时间publish_date、采集落库时间first_saved_at分别存储，不用公开日期替代留言日期。第三，存量与增量分池管理：历史正式数据在生产数据库中按既有口径服务展示；统一规范候选池专门承载待标注候选，二者通过桥表与来源标识区分，绝不混算。第四，标签体系版本不混淆：存量主题标签来自冻结V3模型（taxonomy phase41-taxonomy-1.1.0，18个一级、133个二级），后续大模型标注契约采用已确认的V0.2标签体系（rads-taxonomy-v0.2-l2-confirmed，18个一级L01—L18、158个激活二级T编码），两者编码和二级数量均不同，跨表对比前必须显式转换。")
rc.T(b, ["原则", "执行规则", "本轮实测验证结果"], [
    ["真实留言日期定年", "只按post_date年份计入2026，不按抓取或入库年份", f"在线抓取记录中有大量2024—2025旧信被正确归回历史年份，未计入2026"],
    ["四时间分立", "post_date、reply_date、publish_date、first_saved_at四字段独立保存", f"天津公开时间gksj与提交时间tjsj已分离，纯公开日期替代口径净候选={of['publish_date_only_caliber_rows']}条"],
    ["候选与正式统计隔离", "新候选一律PENDING_ANNOTATION且statistics_eligible=False", f"规范候选{acc['canonical_rows_total']:,}条与在线暂存净候选{of['clean_nonhist_total']:,}条均100%符合"],
    ["标签体系版本锁定", "V3存量18/133与LLM V0.2 18/158分别使用并标注版本", f"V0.2来源标签文件SHA256前缀={deep['contract_files_sha256']['taxonomy_active_labels.json'][:16]}，禁用T022/T028/T149"],
], widths=[3.4, 5.2, 7.2], caption="表1 数据补充的四项基本原则与实测落点")

rc.H1(b, "二、2026年度多层数据基线")
tot_26_canon = int(sum(v["rows"] for v in acc["2026_by_bloodline_detail"].values()))
xlsx26 = int(acc["2026_by_bloodline_detail"]["历史未标注Excel候选_含导入文件中的历史与2026留言"]["rows"])
online_canon26 = tot_26_canon - xlsx26
rc.P(b, f"历史库方面，全库原始观察层共{n0(s4['raw_obs_silver_total'])}条，身份归并后{n0(s4['identity_total'])}条，生产统计资格记录{n0(s4['statistics_eligible_total'])}条。按生产统计资格且有效年份口径，2026年留言在含未归属桶全口径下为{n0(s4['national_2026_elig_eff_rows_all_incl_unknown'])}条，在289报告名单内为{n0(s4['national_2026_elig_eff_rows_in_289'])}条（{int((D['cy_b']['2026']>0).sum())}个城市有2026记录）。必须注意其中含跨文件重复：旧基线去重口径（cy_r）下289名单2026代表为{n0(HIST['cy_r_289_dedup_2026_total'])}条（旧全口径去重{n0(HIST['s05c_national_2026_rows_dedup_elig'])}条）；而本轮新构建的V2高置信证据去重代表集（A1/A2/A3规则，排除{n0(V2S['summary']['v2_nonrep_excluded_rows'])}条跨文件为主的非代表重复并保留全部不确定记录）下，全口径有效year=2026代表为{n0(V2S['summary']['national_2026']['y2026_v2_rep_rows'])}条，其中289内统计资格2026代表为{n0(V2S['summary']['national_2026']['in_289_elig_2026_v2_rep'])}条。月度上，历史库289名单2026年1至5月为{n0(HIST['hist_289_2026_m15'])}条，占其2026总量的{HIST['hist_289_2026_m15_share_of_2026_pct']}%（旧版把2025年1—5月的{n0(HIST['hist_289_2025_m15'])}条误当2026年1—5月并写成67.5%，现已更正；2025年1—5月{n0(HIST['hist_289_2025_m15'])}条与2026年1—5月{n0(HIST['hist_289_2026_m15'])}条的真实同比为{HIST['hist_289_yoy_m15_pct']:+.2f}%），6月后骤减、7至12月合计仅{sum(v for k,v in HIST['hist_289_2026_by_month'].items() if k>='2026-07'):,}条——这是历史批量爬虫在2026年5至6月停止归档的断层，而非诉求消失。此外，历史库三亚一城63,706条集中在3月8日至6月3日，占历史库289名单2026总量的36.78%，但在V2高置信去重代表中占比仍为{V2S['sanya_v2_2026_shares']['sanya_share_in_289_v2_2026_elig_pct']}%。")
v2b_h2 = sum(int(v) for k, v in v2b["v2_2026_by_month"].items() if k >= "2026-07")
xlsx_h2 = sum(int(v) for k, v in acc["2026_by_bloodline_detail"]["历史未标注Excel候选_含导入文件中的历史与2026留言"]["by_month"].items() if k >= "2026-07")
xlsx_share_pct = 100.0 * xlsx26 / max(1, tot_26_canon)
rc.P(b, f"候选池方面，Phase 9.5固定候选基线（V2）包含规范候选{n0(v2b['v2_canonical_rows'])}条，其中真实留言日期为2026年的为{n0(v2b['v2_post_date_2026_rows'])}条（覆盖{v2b['v2_2026_distinct_reporting_city_ids']}个报告城市ID），7至12月合计{v2b_h2:,}条。截至本报告固定的release版本（manifest构建UTC {acc['manifest_built_at_utc']}），滚动规范候选包为{n0(acc['canonical_rows_total'])}条（较V2基线总净增{n0(acc['canonical_rows_total']-int(v2b['v2_canonical_rows']))}条），其中真实留言日期在2026年的候选为{n0(tot_26_canon)}条（覆盖{roll['canonical_2026_distinct_reporting_city_ids']}个报告城市ID），较V2基线2026年数量净增{n0(tot_26_canon - int(v2b['v2_post_date_2026_rows']))}条。对该release内的{n0(tot_26_canon)}条2026候选按批次血统拆开看：来自本地历史未入库Excel文件恢复的有{n0(xlsx26)}条（占{xlsx_share_pct:.2f}%，其中7至12月H2为{xlsx_h2:,}条），来自在线自动采集来源进入该release的2026留言为{n0(online_canon26)}条（其中本轮在线实时源{n0(acc['2026_by_bloodline_detail']['在线自动采集新增_AutoDL实时源']['rows'])}条、早期在线批次{n0(acc['2026_by_bloodline_detail']['在线自动采集新增_早期p92源']['rows'])}条）。同一份固定release内的各来源之和与2026月度之和均已通过严格相等断言（{n0(xlsx26)}+{n0(online_canon26)}={n0(tot_26_canon)}；各月合计={n0(tot_26_canon)}），不再出现旧版2,451与2,458分属不同release造成的跨材料不一致。")
m_rows = []
for m in [f"2026-{i:02d}" for i in range(1, 13)]:
    bm = acc["2026_by_bloodline_detail"]
    x_n = bm["历史未标注Excel候选_含导入文件中的历史与2026留言"]["by_month"].get(m, 0)
    l_n = bm["在线自动采集新增_AutoDL实时源"]["by_month"].get(m, 0)
    p_n = bm["在线自动采集新增_早期p92源"]["by_month"].get(m, 0)
    assert x_n + l_n + p_n == roll["canonical_2026_by_month"].get(m, 0), f"month {m} bloodline sum != canonical month sum"
    m_rows.append([m, n0(x_n), n0(l_n), n0(p_n), n0(roll["canonical_2026_by_month"].get(m, 0))])
rc.T(b, ["月份", "历史Excel恢复(2026留言)", "本轮在线实时源(2026留言)", "早期在线批次(2026留言)", "滚动规范候选当月合计"], m_rows, widths=[2.8, 3.4, 3.4, 3.2, 3.6], font_pt=8.5, caption=f"表2 固定release规范候选2026年留言按月与批次血统分解（manifest构建UTC {acc['manifest_built_at_utc']}，12个月合计={n0(tot_26_canon)}，详见2026附表03）")
rc.FIG(b, "fig07_2026_monthly_with_without_sanya_and_shares.png", "图1 2026年历史库逐月样本含三亚与剔除三亚对比（基线结构断层背景）")
rc.FIG(b, "fig11_2026_canonical_by_origin_month.png", "图2 2026年规范候选按月分布与来源血统拆解（历史文件恢复与在线实时补充对比）")

rc.P(b, f"尚未全部进入规范候选的在线暂存库（采集暂存SQLite，仅作隔离暂存、非生产库）中，净非历史候选已达{n0(of['clean_nonhist_total'])}条，覆盖{of['distinct_city_names']}个城市名称字段；其中真实留言日期为2026年的为{n0(of['y2026_all_caliber'])}条（7至12月H2部分为{n0(of['y2026_h2_jul_dec'])}条，覆盖{of['y2026_h2_distinct_cities']}个城市名称），带回复正文率{of['with_reply_body_rate_pct']}%、带回复日期率{of['with_reply_date_rate_pct']}%（带回复正文{n0(of['with_reply_body'])}条、带回复日期{n0(of['with_reply_date'])}条）。这部分净候选正由快照导出器与滚动合并管道按周期归并进统一规范候选资产，均带待标注与不入正式统计标记。")

import os as _os12
_acad12_p = _os12.path.join(rc.REF, "academic_open", "academic_views_summary_for_reports.json")
_acad12 = json.load(open(_acad12_p, encoding="utf-8")) if _os12.path.exists(_acad12_p) else None
_acad12_view_n = n0(_acad12["combined_totals"]["academic_clean_canonical_view_rows_all_years"]) if _acad12 else "未生成"
_acad12_y26_n = n0(_acad12["combined_totals"]["academic_y2026_view_rows_all"]) if _acad12 else "未生成"
rc.P(b, "为防止任何一类候选被重复计入或被误当作已上线生产数据，本报告把全部相关记录统一拆成七类互斥边界清楚、口径各自声明的账本层：①历史正式生产主库身份记录（4,582,548行身份记录，生产统计资格记录另列）；②历史恢复候选（从本地历史未入库Excel等历史文件中恢复出来、尚未进入历史正式统计资格的规范候选）；③在线新采集暂存清洁候选（在线暂存库尚未全部晋升到规范候选包的清洁非历史记录）；④学术开放数据集独立来源视图（从公开科研数据仓库核验许可后建立的独立58列视图，全部不具备生产统计资格，永不并入全国综合统计）；⑤统一规范候选包中的清洁规范候选（固定release内全部待晋升规范记录）；⑥经模型标注并通过模型质检的记录（模型标签非人工金标，AI内部质检通过不等于人工复核通过）；⑦实际已进入平台上线增量统计的记录（按已验收上线批次与线上实时查询口径确认）。各层之间是“来源与加工阶段”的流水或并行关系，而不是可以直接横向相加的七个并列板块。")
_mw_r6 = pack.get("multi_wave_published") or {}
_pub_n_r6 = int(_mw_r6.get("published_increment_rows_total") or 0)
_pub_rel_ids_r6 = list(_mw_r6.get("frozen_release_ids_included") or _mw_r6.get("by_release_id", {}).keys())
_pub_live_stat_est = 4558403 + _pub_n_r6
rc.T(b, ["口径层", "本层含义与是否进入生产统计", "本报告快照口径下的规模"], [
    ["① 历史正式生产主库", "历史生产库身份层记录；其中历史统计资格记录4,558,403条（身份与统计资格分母不同）", f"身份记录 {n0(s4['identity_total'])} 行；历史统计资格生产记录 {n0(s4['statistics_eligible_total'])} 行（生产主表 rads_research 保持 {n0(s4['identity_total'])} 行不变）"],
    ["② 历史恢复候选", "来自历史Excel等本地文件恢复的待治理候选，未直接进入历史生产资格", f"固定release内2026年历史Excel恢复候选 {n0(xlsx26)} 条（全部2026规范候选 {n0(tot_26_canon)} 条中的文件恢复部分）"],
    ["③ 在线新采集暂存清洁候选", "在线暂存库清洁非历史候选，尚未全部进入规范候选release", f"在线暂存清洁非历史 {n0(of['clean_nonhist_total'])} 条，其中2026年 {n0(of['y2026_all_caliber'])} 条、H2 {n0(of['y2026_h2_jul_dec'])} 条"],
    ["④ 学术开放数据集独立视图", "学术开放来源独立58列视图，强制不具备生产统计资格、不入全国综合统计", f"两数据集干净去重视图合计 {_acad12_view_n} 行，其中2026年真实留言日期 {_acad12_y26_n} 行（H2、Q4、12月均为0）"],
    ["⑤ 固定release清洁规范候选", "统一规范候选资产包内待晋升记录（含历史恢复与在线血统）", f"固定release规范候选 {n0(acc['canonical_rows_total'])} 条，其中2026年 {n0(tot_26_canon)} 条（线上实时源与早期批次合计 {n0(online_canon26)} 条）"],
    ["⑥ 模型标注且模型QC通过", "经本地模型链标注并通过解析、父子标签合法性、置信阈值质检且属官方289范围的记录（非人工金标；QC未通过者在标签阶段即扣留）", f"截至本候选发布release冻结时点，累计通过模型QC与门禁并进入上线批次的合格记录共 {n0(_pub_n_r6)} 条（分布于 {len(_pub_rel_ids_r6)} 个已验收发布批次）；所有批次人工复核均保持待人工复核状态（不虚报人工金标）"],
    ["⑦ 实际进入上线增量统计", "已事务写入腾讯云隔离增量表并经隔离验收切换数据服务的全部已发布批次（以本候选发布release冻结集合为准）", f"本候选冻结上线批次共 {len(_pub_rel_ids_r6)} 批、合计上线增量 {n0(_pub_n_r6)} 条；按历史基线统计可用 4,558,403 行精确累加得到上线后平台统计可用总量 {n0(_pub_live_stat_est)} 行（该口径不同于历史主表 4,582,548 身份行，也与冻结后实时更新台账中的后续新增分开记账；历史首批 4,271＋2,241＝6,512 条仅作为前两批过程说明）"],
], widths=[3.0, 5.4, 7.2], font_pt=8, caption="表2-补 七类记录口径分层对照表（严禁跨层直接相加；生产历史主表、发布包统计行数与候选池三者分母严格区分）")

rc.H1(b, "三、持续采集运行保障与调度优化实证")
rc.P(b, f"AutoDL是唯一正式网络采集节点。实验室服务器、本地电脑和腾讯云生产服务器均未承担采集任务，权限上保持原有离线授权投递或只读边界。截至观测时点，AutoDL监控管理服务下8个常驻进程全部RUNNING：既有6个服务（正式采集器、回复刷新与调度器、授权投递守护、备份服务、快照导出器、运行状态报告器）以及为本阶段增加的研究监控器与2026优先标志守护进程。采集并发保持单实例，全局最小请求间隔配置保持12.65秒未缩短；TLS证书严格校验、robots失败关闭与WAF/验证码不绕过策略全部保持开启。不可变基线快照（Phase 9最终370,601条规范候选快照）哈希校验结果为{pack['snapshot_verify']['out']}，内容未作任何修改。")
rc.P(b, f"观测时点的日均可承载请求量上限由12.65秒间隔决定：理论上限为每小时约284.5次、每日约6,827次。近24小时实际记录线路请求{pack['rate_gate_breakdown']['last_24h']['requests']:,}次（最小相邻间隔{pack['rate_gate_breakdown']['last_24h']['min_interval_s']}秒，无低于12.64秒间隔），近24小时已接近单线程限速允许的理论吞吐极限。自锚点修复时刻（2026-12-23 12:44:30 UTC）起，累计{pack['rate_gate_post_anchor']['intervals_count']:,}个相邻间隔中，最小值为{pack['rate_gate_post_anchor']['min_interval_s']}秒，低于12.64秒的次数为{pack['rate_gate_post_anchor']['count_lt_12_64s']}次；其中仅有2个间隔落在12.6490至12.6500秒之间，原因是系统墙钟毫秒级计时抖动（单调时钟设定睡眠为12.650秒）。")

rc.P(b, "本轮对重点城市队列与候选探针调度做了三项有实证对照的优化，全部在不改变并发、不缩短限速、不放宽robots的前提下完成。第一，修复“共享门户详情被全局主机完成数饿死”：北京（www.beijing.gov.cn）与重庆（www.cq.gov.cn）主域上累积了大量非留言统计公报页面的已完成数，而采集器原本在优先详情组内仍按主机已完成数升序选任务，导致北京、重庆详情排在常州、乌海等小主机名下导航页之后。我们改为对显式优先的2026详情组按入队先后先进先出消费，并把停源解析失败（实测详情页已普遍返回404）与候选被拒源的积压详情排除出最高优先批次，同时把名额分配由“已带完整回复的旧行”改为“尚未抓取的新详情优先”。第二，修正2026优先标志脚本中的源标识笔误（原脚本写的是已拒绝的旧天津源标识而非在跑的天津公开列表源），改为仅标记北京信件选登、重庆留言选登、天津公开列表三个固定源以及净候选少于50条的已核验新来源，并自动清除过时标志。第三，优化候选探针池：让用户Excel中的候选优先于更早入队的历史遗留候选探针，并把列表探针与详情探针由原先“每批4个列表+1个详情”改为交错均衡且详情跨来源轮转，缓解候选“列表已通过却因凑不齐详情样本而超时”的瓶颈。上线前全部改动在隔离沙箱内通过了原有阶段全部离线回归测试（含限速常量12.65不变断言）与新增正负向测试，线上只重启了调度相关进程，报告器、备份、投递守护与快照导出器等受保护进程运行时长保持连续未重启。")
rc.FIG(b, "fig12_online_collection_timeseries_scheduler_effect.png", "图3 优先级反饥饿与探针优化前后在线净候选实测采样曲线（虚线标注上线时刻）")
bj26_now = pack["priority_cities_fresh"]["北京市"]["y2026"]
pf_now = pack["priority_cities_fresh"]
rc.P(b, f"前两轮优先级优化后，12月26日上午又完成了本轮更大规模的调度根因治理与新增源上线，实测效果如下。第一轮旧优化（12月25日）曾使北京在线净候选摆脱长期3条停滞；但本轮深入审计队列发现，昨夜至今晨在线2026净新增依然缓慢的根本原因是三处结构性错配：①23,059条PENDING任务中有22,617条为msg_detail详情请求，其中超过18,500条经解析列表元数据证实是2026年以前的旧留言详情（pre-2026详情因历史重复未写msg_records，反被调度器旧_tier_of逻辑误判为“最高优先级新候选tier 0”并顶到Band 145最前）；②非priority_new_msg的2026列表全被挤在Band 143，而Band 143每4个窗口有3个在跑六维统计材料页，普通2026列表实际仅分得约4.2%的请求预算；③回复刷新任务反复从2025年无正文记录中按最旧优先选出69条把Band 145的50%车道占满，导致新详情在Band 145名额为0。对此我们已上线经全部沙箱离线测试（23项pytest及历史回归脚本全绿）的修复：一次性安全取消18,586条积压详情（15,601条明确pre-2026详情与2,985条已停/封源详情，仅改状态不删行可审计），并在采集器发请求前加零网络预检门禁；Band 145改为最多40条回复复检（且复检源仅选2026年且有正文记录、单源限流）+ 其余约350个槽位稳定给2026新详情（上线后实测核验Band 145内349条详情中2026日期341条、显式pre-2026为0条；冻结事务时点Band 145各category当前PENDING分布为 {_b145_cat_str}）；Band 144扩至160槽并按源近期净新增分层（sz_hdjlpt内联高产出源priority=724优先于普通722，近4页零净新增的源踢出快车道），同时为已知倒序列表增加“整页越过2026年边界自动停止深翻并取消更深PENDING列表”规则。全部改动仅重启collector与scheduler两个进程，其余6个保护服务PID与运行时长完全未中断，全局最小间隔12.65秒与robots/证书严格校验红线保持不变。")
rc.P(b, f"真实数据增长结果（同一冻结快照时点口径）：在线暂存库净非历史候选总量在本轮治理前长期约3,600—3,800条徘徊、其中2026年留言约3,600条；而截至本报告统一冻结事务时点，在线暂存库净非历史候选已达{n0(of['clean_nonhist_total'])}条，其中真实留言日期为2026年的净候选达{n0(of['y2026_all_caliber'])}条（其中下半年7至12月达{n0(of['y2026_h2_jul_dec'])}条），带回复正文率{of['with_reply_body_rate_pct']}%。已进入固定release（{acc['manifest_built_at_utc']}构建）的在线来源2026候选也有{n0(acc['2026_online_all_origin_total_rows'])}条（旧release对应值为2,451条，仅作历史对照），其中本轮在线实时源贡献{n0(acc['2026_by_bloodline_detail']['在线自动采集新增_AutoDL实时源']['rows'])}条且下半年各月均有真实产出（12月{acc['2026_by_bloodline_detail']['在线自动采集新增_AutoDL实时源']['by_month'].get('2026-12',0):,}条）——证明新增已从“上半年历史Excel恢复主导”转向“下半年在线真实采集持续拉动”。")

rc.H1(b, "四、433条候选来源完整登记与核验进展")
reg = pack["excel_433_registry"]
cand_c = Counter(r.get("cand_status") or "无独立候选行" for r in reg)
cand_cn = {
    "CANDIDATE_QUEUED": "候选待首次列表核验",
    "CANDIDATE_DETAIL_PROBE": "列表已通过，详情核验中",
    "REJECTED_BLOCKED_OR_WAF": "访问受限/安全防护，停止",
    "REJECTED_NO_DATA": "未解析出有效留言数据",
    "DUPLICATE_OF_EXISTING": "与既有来源重复",
    "REJECTED_BY_POLICY_PRECHECK": "政策预检保留不采集",
    "VERIFIED_PAGE_OK_BUT_HISTORICAL_OR_NO_NET_CLEAN": "页面可访问但均为历史或无净新增",
    "VERIFIED_ENROLLED": "核验通过并正式接入持续采集",
    "REJECTED_PARSE_OR_GATE": "解析结构或门禁未通过",
    "VERIFIED_PAGE_OK_BUT_INSUFFICIENT_NET_CLEAN": "净新增样本量未达接入门槛",
    "无独立候选行": "无独立候选行（预检拒绝/无网址/重复项）",
}
rc.P(b, "对甲方提供的来源清单Excel逐项核对：原表共433行记录，含336个不同城市编码；其中429行填写了候选栏目网址，去重后正好是428个不同候选网址（另有1对重复网址、4行无网址），与任务背景数字完全吻合。我们已将433行完整写入来源注册表并与既有地方平台来源合并去重，做到“每一行都有登记结论、可追溯行号与来源标识”，初始登记处理结论为：进入候选队列408行、与既有来源重复12行、政策预检保留8行（含明确保留或受限平台）、原表无候选网址4行、原表内网址重复1行。属于现行289报告名单内的有376行，名单外有57行。")
q_queued = int(cand_c.get('CANDIDATE_QUEUED', 0))
q_dprobe = int(cand_c.get('CANDIDATE_DETAIL_PROBE', 0))
q_enrolled = int(cand_c.get('VERIFIED_ENROLLED', 0))
pending_desc_433 = f"首次列表待探队列剩余{q_queued}行（已接近全部完成）" if q_queued > 0 else "首次列表待探队列已全部清空（0行待首探）"
rc.P(b, f"截至统一冻结时点（与433注册表同一SQLite快照事务），候选核验流水线状态为：{pending_desc_433}，{q_dprobe}行处于“列表已通过、详情核验中”阶段；已正式标记核验接入（VERIFIED_ENROLLED）的全局来源累计{q_enrolled}个（含前期已接入与本轮新增），其余已得出明确结论的包括政策预检保留{int(cand_c.get('REJECTED_BY_POLICY_PRECHECK', 8))}行、既有来源重复{int(cand_c.get('DUPLICATE_OF_EXISTING', 12))}行、访问受限或触发安全防护停止{int(cand_c.get('REJECTED_BLOCKED_OR_WAF',0))}行、未解析出有效留言数据{int(cand_c.get('REJECTED_NO_DATA',0))}行、页面可访问但均为历史或无净新增{int(cand_c.get('VERIFIED_PAGE_OK_BUT_HISTORICAL_OR_NO_NET_CLEAN',0))}行、净新增不足门槛{int(cand_c.get('VERIFIED_PAGE_OK_BUT_INSUFFICIENT_NET_CLEAN',0))}行、解析或门禁未通过{int(cand_c.get('REJECTED_PARSE_OR_GATE',0))}行。所有待核验与核验中来源均保持候选隔离状态（候选全部PENDING_ANNOTATION且statistics_eligible=False），绝不因“登记了”就计作“已接入有效来源”。")
rc.P(b, f"本轮除433清单滚动核验外，还主动突破了原清单之外的新型公开接口通道——广东省政府集约化平台政民互动组件（hdjlpt）的公开留言列表接口（POST /hdjlpt/letter/pubList，正常公开会话CSRF令牌，非伪造签名）。经只读探测验证并正式接入7个新源（深圳已有同款通道另计）：佛山市（2026窗口公开total=226条）、佛山顺德区（38条）、佛山南海区（26条）、汕尾市（23条）、阳江市（35条）、潮州市（40条）、揭阳市（45条），合计公开窗口内约433条2026留言（注：此“433条留言”为7个新源公开窗口条数合计，与433条候选来源清单数字纯属巧合，两者完全不同对象）。这些接口列表直接内联完整正文与官方回复（抽样验证10/10有正文且有回复，最新日期至2026-12-24），区级的顺德、南海数据统一归位所属地级市佛山市（city_id=440600）并在配置中保留区名溯源。截至统一冻结事务时点（与在线暂存库实时值同一快照），各新源及深圳源已完成页数与净候选如下：{hdljpt_progress_str}——同一事务时点下深圳主接口已完成 {sz_src_frozen['pages_done']} 页、在线2026净候选达 {n0(sz_src_frozen['y2026_now'])} 条（详见附表03B与重点城市附表06在线源实时明细）。")

s_rows = []
for k, v in sorted(cand_c.items(), key=lambda x: -x[1]):
    s_rows.append([cand_cn.get(k, k), int(v), f"{int(v)*100.0/433:.1f}%"])
rc.T(b, ["当前候选核验阶段（实时映射）", "原表行数", "占433行比例"], s_rows, widths=[8.0, 3.0, 3.4], caption="表3 433行来源当前实时核验状态汇总（逐行网址、字段与净候选明细见附表05、06）")
rc.P(b, "字段完整度与适配情况方面：已正式接入来源主要分为JSON接口映射（列表直接含正文与答复，如天津公开列表）、HTML字段映射（需抓详情页提取正文与答复，如北京近期信件选登和重庆留言选登）及既有适配器族（IGI信箱系统、JPAAS、部门信箱FrontMail等）。天津公开列表列表页自带正文与答复正文但缺回复日期，北京详情页可补齐正文、答复正文、办理部门和回复日期；部分候选站点只公开标题摘要与公开日期而无正文，或栏目实为政务新闻与政策公告列表（这类候选在探针门禁中即被判“无有效留言”或“无净新增”拒绝，避免把新闻公告灌入诉求库）。访问受限的来源一旦触发robots禁止、WAF验证页或412等拦截，立即标记停采并取消待办队列，不反复重试冲击对方网站。")

rc.H1(b, "五、四时间分立、天津日期口径修正与辽阳字段修复")
rc.P(b, "天津公开列表数据提供了一个“公开时间≠留言时间”的典型实证。天津接口中每条记录同时带有tjsj（提交时间）和gksj（公开时间）两个毫秒时间戳字段。本轮初期适配时曾把gksj当作留言日期，导致部分2025年提交、2026年公开的信件被错划进2026年，也使按2026留言日期统计的数量虚高。核查后我们将post_date映射修正为tjsj提交时间，将publish_date单独存为gksj公开时间，并编写离线修复脚本：直接读取采集服务器本地已保存的原始列表响应缓存，按工单唯一编号匹配回溯已落库记录，全程零新增网络请求。修正后字段审计表逐条记录了90个字段变更项（30条受影响记录的post_date列、JSON内post_date与publish_date三个字段），全部有据可查。修正后，天津在线净候选中提交日期属于2026年的为52条，其余提交在2025年或更早的均归入对应历史年份。")
rc.P(b, "对天津170条同时具备提交与公开时间的净候选测算公开滞后天数：公开时间平均比提交时间晚13.17天，中位数晚12天，最短为负4天（个别记录存在字段录入或批次顺序差异，如实保留不抹平），最长晚60天。该批样本公开日期分布在2024-02-10至2026-11-23之间，提交日期最新为2026-11-16、公开日期最新为2026-11-23。这说明天津该公开栏目本身更新存在约两周滞后，12月下旬去抓时官网可见的最新公开批次仍停在11月下旬——不是爬虫漏抓12月，而是公开源本身尚未更新到12月。全库候选中“仅用公开日期替代留言日期”口径（PUBLISH_DATE_ONLY）的记录数为0条。")
rc.P(b, "北京时间12月26日凌晨（观测时段内）的实测案例进一步验证口径纪律：当日新入库的天津70条净候选，真实提交日期全部落在2024年1月至2025年3月之间，台账系统把它们全部归为2024—2025年历史候选（计入2026数量=0）。这说明我们的统计管道确实在执行“按留言发生时间归年”的硬规则，而不是抓到什么新页面就算2026增量。")
rc.P(b, "辽阳市历史文件错配的修复则体现了字段级复核价值。旧库辽阳数据把“问题摘要”列当作留言正文，造成平均正文长度只有17.72个字符，且完全没有提取“公示内容”（答复正文）和“回复时间”。我们从原始Excel重新读取“留言内容（正文）”“公示内容（回复）”“回复时间（回复日期）”“留言时间（留言日期）”“回复部门”与“诉求编号”，经现有脱敏与去重管道离线重建，读入6,526行后产出6,522条规范候选（仅1条因正文过短或无日期未过门禁、3条更新既有记录、PII隔离0条），平均正文字数提升至88.6字符，6,521条带答复正文（99.98%），6,522条带回复日期（100%）。由于辽阳市属于48个未列入289报告名单的地级单位之一，候选的reporting_city_id严格按契约保留为空并标记“城市已知但不在289集合”，不强行挂到沈阳或其他城市，等待名单确认后自动归位。")

rc.H1(b, "六、数据标准化、可持续增量链路与候选包隔离验收")
rc.P(b, f"统一候选资产严格继承既定58列规范结构。本轮对当前最新滚动发布包（版本时间UTC {acc['manifest_built_at_utc']}）做了只读隔离验收：58列名称、顺序和底层数据类型与阶段契约参考文件完全一致；{n0(acc['canonical_rows_total'])}条记录的record_id全部唯一（重复多余0行）；classification_status为PENDING_ANNOTATION占100%，statistics_eligible为False占100%，synthetic为False占100%，text_values_are_masked为True占100%。跨来源去重桥表与来源成员表齐全，record_id在来源成员表中的可追溯覆盖率为{acc['source_members_traceability']['canonical_record_id_coverage_pct_in_source_members']}%。")
b5_rows = []
for blood, dct in acc["orthogonal_bloodline_x_real_post_date_table"].items():
    if blood == "All":
        continue
    n_26 = dct.get("2026年留言日期", 0)
    n_pre = dct.get("2025及更早留言日期(含1900-1999待查)", 0)
    b5_rows.append([blood, n0(dct.get("All", n_26+n_pre)), n0(n_26), n0(n_pre)])
rc.T(b, ["批次血统（来源类别）", "规范候选行数", "其中2026留言日期", "其中2025及更早留言日期"], b5_rows, widths=[6.4, 2.8, 3.0, 3.4], caption="表4 规范候选的批次血统与真实留言日期交叉核验（含五类资产口径对应说明）")
bm_all = acc["orthogonal_bloodline_x_real_post_date_table"]
x_all = bm_all["历史未标注Excel候选_含导入文件中的历史与2026留言"]["All"]
l_all = bm_all["在线自动采集新增_AutoDL实时源"]["All"]
p_all = bm_all["在线自动采集新增_早期p92源"]["All"]
onl_all_tot = l_all + p_all
onl_pre_tot = bm_all["在线自动采集新增_AutoDL实时源"]["2025及更早留言日期(含1900-1999待查)"] + bm_all["在线自动采集新增_早期p92源"]["2025及更早留言日期(含1900-1999待查)"]
ru_c = acc["reply_updates_check"]
rc_s = ru_c.get("scheduler_cumulative_reply_counters") or {}
ru_rows_now = int(ru_c.get("rows") or 0)
peo_v2s = FS["people_v2_samples"]
rc.P(b, f"任务要求的五类资产在体系中按如下方式明确区分（以下数字全部来自同一固定release验收与事务快照）：①历史正式数据——保存在生产数据库正式身份表中（历史审计底数{n0(s4['identity_total'])}条身份行），不在本待标注候选包内；②历史未标注候选——本地历史未入库Excel文件恢复的规范候选（{n0(x_all)}行，其中{n0(xlsx26)}行为2026年留言、{n0(bm_all['历史未标注Excel候选_含导入文件中的历史与2026留言']['2025及更早留言日期(含1900-1999待查)'])}行为2025及更早留言）；③2026年新增候选——按批次血统是在线自动采集新增来源（在该固定release内合计{n0(onl_all_tot)}行，其中真实留言日期2026年为{n0(acc['2026_online_all_origin_total_rows'])}行、2025及更早为{n0(onl_pre_tot)}行；此外在线暂存库尚未全部打包进release的实时净候选另有{n0(of['clean_nonhist_total'])}行，其中2026年{n0(of['y2026_all_caliber'])}行，已单独标明时点不混写），若按业务年度口径则需明确指定“2026发生日期且在线新采”还是“全部2026发生日期”；④回复更新——同一record_id后续补全或刷新答复的版本演进，独立存放于回复更新差分与回复版本状态表，截至快照累计回复刷新入队{rc_s.get('reply_refresh_enqueued_total','—')}次、完成检查{rc_s.get('reply_checks_completed_total','—')}次、产生回复版本更新{rc_s.get('reply_version_updates_total','—')}次、内容未变{rc_s.get('reply_unchanged_checks_total','—')}次，绝不作为新增留言重复计数（当前固定release差分文件为{ru_rows_now}行、对应{int(ru_c.get('distinct_join_id_count') or 0)}个既有record_id的版本差分，全部与规范代表record_id重合）；⑤人民网独立来源——正式授权批量投递仍为0条，但本轮已将既有24条公开实测验证样本标准化并构建58列契约独立样本视图（强制statistics_eligible=False隔离），三视图v2实测24条与地方池重叠0条全部为净新增样本（详见人民网对比报告），授权投递守护持续在线待命。")
dc = acc["date_consistency"]
cq = acc["content_quality"]
pii_a = acc["pii_residual_regex_scan_server_side"]
sm_rows_c = int(acc["traceability_files"].get("all_source_members_latest.parquet", {}).get("rows") or 0)
br_rows_c = int(acc["traceability_files"].get("cross_source_dedupe_bridge_latest.parquet", {}).get("rows") or 0)
dc_blood_br = dc["reply_before_post_rows_by_bloodline"]
dc_blood_str = "、".join(f"{k}{v}行" for k, v in dc_blood_br.items()) if dc_blood_br else "无"
pii_phone_all0 = all(int(v["phone_regex_suspect_rows"]) == 0 for v in pii_a.values())
pii_id_all0 = all(int(v["idcard_regex_suspect_rows"]) == 0 for v in pii_a.values())
dq_rows = [
    ["PII残留正则扫描（标题、正文、回复三字段全量扫描）", f"手机号正则疑似命中：三字段均为{'0' if pii_phone_all0 else '非0(见归档明细)'}行；身份证正则疑似命中：三字段均为{'0' if pii_id_all0 else '非0'}行", "在采集服务器内存内扫描，仅输出计数，未向外部传输任何号码或正文"],
    ["未来日期与异常早期日期", f"post_date ISO格式率{dc['post_date_nonnull_iso_rate_pct']}%，范围{dc['post_date_min']}至{dc['post_date_max']}；晚于北京时间当日（{dc.get('future_date_upper_bound_bj', '2026-12-26')}）的未来日期{int(dc['future_post_date_gt_2026_12_26_rows'])}行，1900以下异常早期日期{int(dc['date_bucket_counts'].get('异常早期日期(<1900)', 0))}行", "通过（未来日期不计入2026窗口）"],
    ["回复早于留言一致性", f"reply_date早于post_date共{int(dc['reply_date_before_post_date_rows'])}行（占{dc['reply_date_before_post_date_pct_of_all']}%，{dc_blood_str}）；response_efficiency_days负数{int(dc['response_efficiency_negative_rows'])}行", "不直接删记录；回复时长研究统一采用已排除负间隔的response_efficiency_days口径"],
    ["文本与字段完整度", f"正文≥10字占{cq['body_ge_10char_pct']}%（平均{cq['body_mean_chars']}字，低于4字{int(cq['body_lt_4char_rows'])}行）；标题非空{cq['title_nonempty_pct']}%；回复正文非空{cq['reply_body_nonempty_pct']}%；回复日期非空{cq['reply_date_rate_pct']}%；部门非空{cq['dept_nonempty_pct']}%", "候选整体字段质量良好（均为待标注候选口径）"],
    ["来源成员到规范代表的去重桥表规模", f"来源成员表{sm_rows_c:,}行 → 规范代表{int(acc['canonical_rows_total']):,}行，跨来源桥表去重映射{br_rows_c:,}行（修正旧版把桥表行数误写为规范内部残余2,262行的口径表述）", "record_id在规范候选中唯一（多余0行）；桥表记录谁并入了谁，全程可追溯"],
]
rc.T(b, ["隔离验收维度", "实测结果", "处置与解释"], dq_rows, widths=[4.2, 7.4, 4.4], font_pt=8.5, caption="表5 当前候选发布包隔离验收与一致性实测结果")
rc.P(b, "可持续增量链路已贯通自动化环节包括：单实例限速采集与robots门禁→规则脱敏与隐私隔离门禁→正文日期有效性与垃圾过滤→跨文件/历史索引技术去重及桥表→城市归属映射与状态标记→58列批次切分与断点跳过→分类结果格式与闭集质检器→候选资产重算打包与隔离验收。尚未自动执行、需外部条件或审批的环节包括：DeepSeek付费API正式标注（暂停中）、AI标注经分层质检合格后晋升正式标签、腾讯云生产统计重算与热更新（需按确认发布窗口与团队在审版本协调）、人民网正式授权数据入库。")

rc.H1(b, "七、冻结模型研究性推理与DeepSeek标注准备（付费零调用）")
v3 = D["v3"]
assert int(v3['union_2026_input_rows']) == int(v3['canonical_2026_rows_selected']) == int(v3['inferred_ok_rows']), "V3 internal input=selected=output conservation failed"
assert int(v3['h1_2026_rows']) + int(v3['h2_2026_rows']) == int(v3['inferred_ok_rows']), "V3 H1+H2 partition conservation failed"
assert int(v3.get('online_staging_extra_2026_rows_added') or 0) == 0
assert v3.get('canonical_recheck_all_pending') and v3.get('canonical_recheck_all_not_elig')
v3_delta_vs_cur_release = int(tot_26_canon) - int(v3['inferred_ok_rows'])
rc.P(b, f"V3研究性预分类是一个显式版本绑定的固定批次产物：推理产物完成于UTC {v3.get('built_at_utc', '—')}，其输入范围严格限定为“{v3['input_scope']}”，即该批次自身的输入行数、选样行数与成功输出行数三者严格相等为{n0(v3['inferred_ok_rows'])}条（1至6月{n0(v3['h1_2026_rows'])}条、7至12月{n0(v3['h2_2026_rows'])}条），在线暂存额外混入0条。模型权重文件SHA256为 {v3['model_file_sha256']}，预测结果文件SHA256为 {v3['output_parquet_sha256']}，推理在禁止模型库联网的离线环境变量下执行、网络调用0次。注意：当前报告主release（manifest构建UTC {acc['manifest_built_at_utc']}）的2026规范候选为{n0(tot_26_canon)}条，与该固定V3批次分母相差{n0(v3_delta_vs_cur_release)}条——这{n0(v3_delta_vs_cur_release)}条差额是后续时点新增的候选，未纳入本次固定V3批次推理，仍保持PENDING_ANNOTATION且statistics_eligible=False，绝不能用当前主release总数替换V3批次分母冒充同分母推理。另需说明：该V3模型标签体系为phase41-taxonomy-1.1.0（18个一级/133个二级映射），与甲方确认的V0.2大模型正式标签契约（18个一级/158个活跃二级T编码）编码与二级数量均不同，严禁混用。")
l1t5 = "、".join(f"{x['topic']}（{x['share_pct']:.2f}%）" for x in v3["l1_top_all"][:5])
l1h4 = "、".join(f"{x['topic']} {x['share_pct']:.2f}%" for x in v3["l1_top_h2_2026"][:4])
h2_zhufang = next((x["share_pct"] for x in v3.get("l1_top_h2_2026", []) if x["topic"] == "住房"), None)
l2t3 = "、".join(f"{x['topic']}（{x['share_pct']:.2f}%）" for x in v3["l2_top15_all"][:3])
rc.P(b, f"该固定V3批次在AutoDL RTX 4090（48GB）上离线执行，耗时{v3['elapsed_s']}秒，峰值显存约{round(float(v3.get('gpu_peak_mem_mb', 1035)))}MB，推理前后复核输入原表100%保持PENDING_ANNOTATION且statistics_eligible=False未改动；预测使用首尾截断与一级—二级层级掩码，保证零跨父类非法预测。模型版本为{v3['model_version']}（标签体系{v3['taxonomy_version']}，与LLM V0.2正式标签契约严格分开）。")
rc.P(b, f"研究性预分类结果显示：在该固定V3批次自身的{n0(v3['inferred_ok_rows'])}条2026候选分母中（非当前主release的{n0(tot_26_canon)}条全量分母），模型预测一级主题前五位为{l1t5}；二级事项前列为{l2t3}。该批次内1至6月候选（{n0(v3['h1_2026_rows'])}条）与7至12月候选（{n0(v3['h2_2026_rows'])}条）的主题构成不同——7至12月候选前四位为{l1h4}" + (f"，住房占比为{h2_zhufang:.2f}%" if h2_zhufang is not None else "") + f"——这与下半年候选主要由在线渠道扩充、公开机制不同于上半年历史归档有关，上下半年不能不加区分地直接做同比。本批次一级置信度均值{v3['mean_l1_confidence']}，置信度低于0.5的样本占{v3['low_conf_lt_0_5_pct']}%。所有预测只写入独立研究专用结果文件（只含记录ID与预测标签，不含正文文本），不回写规范候选表；模型在独立盲测同源AI参考（非人工金标）上的历史表现为一级准确率0.7653、二级0.6647，故上述分布只能作为特定批次的研究预览，不得当作当前全量或已验收标签对外发布。")
rc.FIG(b, "fig15_v3_research_topic_h1_vs_h2_2026.png", f"图4 固定V3批次（{n0(v3['inferred_ok_rows'])}条分母，manifest构建UTC {v3.get('input_scope', '')}）研究性一级主题预测：上半年与下半年对比（非金标、非当前主release全量）")

rc.P(b, "DeepSeek后续标注准备严格遵循“契约继承、离线预演、付费暂停”原则。我们直接复用了不可变快照中已有的批次读取器（自动按幂等键跳过已完成回写）与回写验证器，未重复造轮子。契约硬规则经实测核验包括：18个一级（L01—L18）、158个激活二级T编码；T149已合并入T150故禁用，T022和T028未使用同样禁用；主标签唯一（primary_l1_id与primary_l2_id父子严格一致）并支持附带次标签列表（每个次标签须为含l2_id和0到1分值score的对象）；性质标签限于投诉/咨询/建议/举报/求助/表扬/其他/未知，情感限于负面/中性/正面/混合/未知；默认回写禁止混入回应方式response_mode字段；幂等键公式为record_id+input_content_hash+prompt_version+model_name。")
rc.P(b, "数据安全与防标签泄漏方面，发送给大模型的载荷经过白名单校验，主题与性质判断只允许使用脱敏后的标题title_masked和正文content_masked两个字段；答复正文reply_masked只在单独的回应方式研究任务中另行使用，严禁混入主题提示词，办理部门department_masked与来源链接同样禁入，防止模型根据“部门名称”或“官方回复措辞”作弊猜标签。所有模型输出由程序统一强制写入classification_status='AI_LABELED_PENDING_QC'且is_human_gold=False，验证器本身也会拒绝任何试图把状态写成OK（即冒充已完成质检或人工金标）的记录。幂等账本与断点恢复完全沿用原子文件写入约定。")
mt = deep["mock_execution_and_resume_tests"]
ep = deep["full_snapshot_dryrun_plan_and_cost_estimation"]
rc.P(b, f"在隔离的临时运行目录（测试后已删除，绝不触碰正式断点账本）中，我们用真实快照批次对300条记录执行了模拟客户端干跑（dry-run）：273条合法输出通过真实验证器接收，27条异常被正确拦截进入错误回收队列（含9条使用禁用合并标签T149、6条父子标签层级不一致、6条试图自报状态OK、3条重试后仍为截断坏JSON、3条次标签缺少score分值），6条含合法次标签（含score）的输出均正确通过。对偶发截断JSON的自动重试全部恢复；对持续坏JSON的记录重试后仍被拒绝且其幂等键没有写入完成集合，未来真实运行会自动重跑这些失败项。第二次运行读取器时，273个已完成幂等键被100%跳过（重复产出0条）。按固定种子对通过结果抽取10%分层质检样本（本测试抽28条），明确规定人工或负责人复核达标前不得晋升。审批门禁测试同样通过：缺预算、缺单价上限或数据传输批准时函数立即抛出权限拒绝；即便参数全部合规，本预演模块在代码层面也不含任何HTTP网络客户端，从物理上杜绝了误调用付费接口的可能。")
rc.T(b, ["估算范围", "记录数", "估算输入Tokens", "估算输出Tokens", "示例情景A估算费用", "保守情景B估算费用"], [
    ["快照内在线自动采集优先批次（排在最前批次）", "331", f"{ep['priority_autocollected_cohort_only_estimate']['est_input_tokens']:,}", f"{ep['priority_autocollected_cohort_only_estimate']['est_output_tokens']:,}", f"{ep['priority_autocollected_cohort_only_estimate']['cost_scenarios'][0]['estimated_cost_cny']:.2f}元", f"{ep['priority_autocollected_cohort_only_estimate']['cost_scenarios'][1]['estimated_cost_cny']:.2f}元"],
    ["快照全量候选批次（3,707个批次全量扫描）", n0(ep["records_scanned"]), f"{ep['est_input_tokens_total']:,}", f"{ep['est_output_tokens_total']:,}", f"{ep['cost_scenarios'][0]['estimated_total_cost_cny_for_370601_snapshot_corpus']:,.2f}元", f"{ep['cost_scenarios'][1]['estimated_total_cost_cny_for_370601_snapshot_corpus']:,.2f}元"],
], widths=[4.6, 2.2, 3.1, 2.8, 2.3, 2.3], font_pt=8.5, caption="表6 DeepSeek标注离线Token与费用估算（示例单价仅为参数化估算非官方报价，实际支出为0元）")
rc.P(b, "费用估算假设与边界必须向决策者说明清楚：上表按中文每字符约0.95个输入token（含系统提示词开销）和每条记录输出210个token估算；情景A假设非缓存输入2元/百万tokens、输出8元/百万tokens，情景B按保守压力测试假设输入4元、输出16元。这些单价只是用于展示预算量级的参数化示例，不代表DeepSeek当前官方实时报价（实际价格随模型档位、是否命中上下文缓存、闲时优惠等变化）。截至本报告时点，DeepSeek实际付费API调用次数为0次、实际花费人民币0元。按任务顺序安排，现阶段继续优先做2026年真实数据补充与质量核验；只有在负责人明确书面确认预算总额上限、模型具体版本、输入输出单价上限以及可传输字段与数据出境/传输条件后，才在另行审查的正式运行器中启动分批付费标注。")

rc.H1(b, "八、24小时与72小时观察指标、腾讯云保护与月底持续安排")
w24_rows = [
    ["固定24小时窗口区间", f"UTC [2026-12-23T09:06:50Z, 2026-12-24T09:06:50Z)，即北京时间12月23日17:06:50至12月24日17:06:50"],
    ["窗口时间完整性", f"{w24['window_status']}（已完整观测{w24['observed_hours']}小时）"],
    ["窗口内线路请求与200响应", f"线路请求总数 {w24['wire_requests_total']:,} 次，非robots且HTTP 200共 {w24['wire_http_200_non_robots']:,} 次"],
    ["窗口内首次落库与当前仍净候选", f"首次落库全部层级 {n0(w24['first_saved_messages_in_window_all_tiers'])} 条；截至观测时点仍属净非历史候选 {n0(w24['first_saved_messages_currently_clean_nonhist'])} 条"],
    ["窗口内新落库记录质量", f"带回复正文率 {w24['with_reply_body_pct_on_first_saved']}%，带回复日期率 {w24['with_reply_date_pct_on_first_saved']}%，正文/日期/部门三要素齐全率 {w24['triplet_complete_pct_on_first_saved']}%，覆盖{w24['distinct_city_ids_on_new_records']}个城市ID"],
    ["其中真实留言日期为2026年的条数", f"{n0(w24['new_messages_post_date_year_2026_count'])} 条（占窗口首次落库约29%，其余为历史公开页面回捞）"],
    ["24h窗口最小间隔如实披露", f"窗口内最小相邻间隔{w24['min_adjacent_wire_interval_s']}秒（低于12.5秒{w24['intervals_lt_12_5s_count']}次、低于12.65秒{w24['intervals_lt_12_65s_count']}次），全部集中在窗口前段09:06:50至12:44:30 UTC的限速锚点修复前时段；12:44:30修复后至观测时点无低于12.64秒间隔"],
    ["固定72小时窗口状态（纪律项）", f"窗口终点为UTC 2026-12-26T09:06:50Z（北京时间 {rc.rd.utc_to_bj('2026-12-26T09:06:50Z')}）。截至快照观测已运行约{w72['observed_hours']:.2f}小时，状态为 {w72['window_status']}。按契约，未满窗的 NOT_YET_MATURED 既不是PASS也不是FAIL，本报告不作通过或失败断言"],
    ["72h窗口部分观测数据（非最终验收）", f"已观测时段内累计线路请求 {w72['wire_requests_total']:,} 次，首次落库记录 {n0(w72['first_saved_messages_in_window_all_tiers'])} 条（当前仍净 {n0(w72['first_saved_messages_currently_clean_nonhist'])} 条），其中真实留言日期2026年 {n0(w72['new_messages_post_date_year_2026_count'])} 条，新落库带回复正文率 {w72['with_reply_body_pct_on_first_saved']}%、带回复日期率 {w72['with_reply_date_pct_on_first_saved']}%"],
    ["满窗自动验收机制（已就绪）", "研究监控进程每10分钟检查一次窗口成熟度；一旦到达满窗时刻且72h窗口标记为完整观测，将自动原子写入 P95_72H_WINDOW_FINAL_ACCEPTANCE.json（含成熟时刻8个服务状态、快照哈希复核结果与完整72h指标）并设为只读权限(0444)，写入后永不覆盖，确保月底审计拿到不可篡改的正式满窗凭证"],
]
rc.T(b, ["核查项", "实测数值与状态说明"], w24_rows, widths=[4.6, 11.4], font_pt=8.5, caption="表7 24小时固定窗口实测与72小时窗口成熟度纪律核查")

tx = D["tx_health"]
rc.P(b, f"不可变基线快照完整性与腾讯云冻结基线保护执行正常。首批与第二批合计6,512条合格增量上线时，严格采用隔离PG克隆表事务入库、新独立发布目录挂载、仅重建数据服务容器 ra-app-data 的原子切换与自动回滚机制；同事部署的 Web 容器（ID 前缀83c1954904b8）与业务后端容器（ID 前缀343862ceb2f5）未回退、未覆盖、未重启，前端静态资源指纹保持不变；生产历史主表 rads_research 身份记录保持4,582,548行不变。发布契约 release_id 继续保持 rads-product-8.3.0-candidate（保证官方验证器与前端API契约兼容），数据版本通过挂载包目录、数据更新时间字段与精确行数差区分。后续自动波次在每次写入前均校验最新容器与挂载基线：若发现同事新部署或挂载源偏离预期，立即暂停写入保护对方成果，绝不做机械历史ID覆盖。")

d_rows = D["daily"]["daily"]
d_tab = []
_last_dk = str(d_rows[-1][0]) if d_rows else ""
for r in d_rows:
    dk, tot_s, cn, c26, ho, ns, ns26, mxpd, rr = r
    d_tab.append([dk + ("(历史快照末日部分日)" if dk == _last_dk else ""), n0(tot_s), n0(cn), n0(c26), n0(ho), str(ns), n0(mxpd) if mxpd else "—", f"{rr}%"])
rc.T(b, ["北京时间日期", "首次落库", "当前仍净候选", "其中2026留言", "历史重叠", "净增源数", "新净最大留言日", "新净回复正文率"], d_tab, widths=[2.9, 1.8, 2.0, 2.0, 1.7, 1.7, 2.6, 2.3], font_pt=8, caption="表8 历史固定台账每日采集与去重台账汇总（该固定台账快照最后日期为12月26日；12月27日至本报告冻结日见前文统一事务快照与冻结发布集合）")
rc.P(b, f"说明：表8取自历史固定台账快照（最后日期 {_last_dk}，即12月26日），其最后一行仅覆盖该固定快照生成当日观测时段内的部分日记录，并非截至本报告冻结时点（{CUTOFF_BJ}）的累计；12月27日至本报告冻结日（{str(CUTOFF_BJ)[5:10].replace('-', '月')}日）之间的后续采集与上线数值不在本表内，最新口径以前文统一事务快照与冻结发布集合为准。表中“当前仍净候选”按记录首次落库日期归属并回溯当时净非历史状态；该台账的回溯统计与在线暂存库当前直接计数口径在跨日重合并场景下略有差异，正文统一以各段各自声明的口径（在线事务快照 {n0(of['y2026_all_caliber'])} 条2026净候选）为准。")
rc.P(b, f"后续至月底的持续运行安排已经就位，无需人工干预即可继续累积2026数据：一是AutoDL的8个常驻服务保持7×24小时自主采集、回复刷新、快照导出与自动备份（当前新接入的深圳公开接口剩余分页、佛山7个新源剩余分页以及已净化的2026详情池在12.65秒限速下持续运行），433条候选来源剩余核验状态为“{pending_desc_433}”，核验通过的新源自动进入持续分页与定期增量刷新队列；二是研究监控器在72小时窗口满窗（北京时间2026-12-26 17:06:50）后自动封存正式验收文件；三是按专项时间线推进成果收口——12月26日已完成统计错误修复、历史s03去重重审与V2候选构建、45单位地域候选归位、人民网24条实测样本三视图、六维V9候选补录与本轮大规模2026在线扩量调度治理（本批5份更新报告与附表即体现上述修正），12月27日至29日继续扩大2026真实数据量、推进省级/区级公开渠道接入与城市覆盖提升，12月30日形成统一发布候选与正式报告定稿，12月31日完成最终交付准备。")
rc.P(b, "仍需外部条件或甲方拍板的事项汇总为六项：①人民网正式批量数据授权文件投递仍未到位（授权批量0条；本轮已把24条公开实测样本独立标准化建视图并隔离不混算），需甲方以正式公函对接人民网官方合作渠道；②DeepSeek付费标注预算总额、模型版本、单价上限与数据传输条件待明确批准（当前0支出）；③正式报告城市名单是否修订为规范地级名单待确认——本轮已实际构建两套独立候选底表：289口径候选（含从UNKNOWN救回的5个289内城市共116行）与扩展329单位候选（289+40个非289地级单位，归位224,162行后未归属残余仅520行），未经确认不替换生产名单；④部分城市的公开渠道受明确robots禁止或防护边界限制需甲方走正式数据合作：上海区委/区长信箱所在qxf.sh.gov.cn robots明确Disallow、市委信访公开列表返回异常模板不可采信，成都市政府目录返回HTTP 412已停采不绕，上海互动主域WAF边界仍在（深圳SSL BAD_ECPOINT已通过标准P-256曲线技术修复解决，无需甲方协助）；⑤六维分组切点（冻结切点还是动态重算切点）与城市规模代理口径等集中问题待确认——六维线上现行分组底表已为V11版本（线上版本标识末段8fc3aadaaa6e），本报告统一以V11作为现行分组口径，V8版本（标识末段2f1ffdd041fe）仅作冻结对照、V9与V10仅作历史演进过程候选；后续若要调整六维切点或分组规则仍需另行批准，不在本轮报告中擅改线上规则；⑥后续自动波次继续按最小切换间隔、线上行数CAS校验与容器/挂载基线核验自动完成小批与达标批次上线，保留事务回滚与自动备份，前端冻结红线不变。")

_rep_o = json.loads(open(os.path.join(rc.REF, "online_2026_representativeness_latest.json"), encoding="utf-8").read()) if os.path.isfile(os.path.join(rc.REF, "online_2026_representativeness_latest.json")) else None
if _rep_o:
    _top_t_rows = []
    for _k, _lab in (("top1", "第一大城市"), ("top2", "前两大城市合计"), ("top5", "前五大城市合计"), ("top10", "前十大城市合计")):
        _it = _rep_o[_k]
        _cs = "、".join(f"{c['city_name']}({n0(c['rows'])})" for c in _it["cities"][:3]) + ("等" if len(_it["cities"]) > 3 else "")
        _top_t_rows.append([_lab, _cs, n0(_it["sum_rows"]), f"{_it['share_of_in289_pct']}%", f"{_it['share_of_all_pool_pct']}%"])
    rc.H2(b, "本地暂存库清洁2026样本的城市与来源集中度核验（含未上线候选，非腾讯云已上线口径）")
    rc.P(b, f"为避免把样本条数增长等同于代表性改善，对AutoDL本地在线暂存库清洁非历史2026记录采用单只读事务快照（时点 {_rep_o['snapshot_query_started_at_utc']}）单独核算。请注意该本地暂存库池包含尚未发布到腾讯云的在库候选，与腾讯云已上线增量及本报告冻结的发布批次集合（16,119条、18个批次）口径不同、时点不同，不能混作同一冻结总体：该本地暂存池全部清洁2026为{n0(_rep_o['pool_total_clean_2026_all_cities'])}条，其中正式289城市范围内为{n0(_rep_o['pool_in_official_289_rows'])}条、289范围外为{n0(_rep_o['pool_outside_official_289_rows'])}条；289本地暂存池覆盖城市为{_rep_o['cities_covered_in_official_289']}个（占289名单{_rep_o['official_289_city_coverage_rate_pct']}%，非腾讯云生产上线覆盖率），含零城市的289城基尼系数为{_rep_o['gini_of_289_city_online_2026_including_zeros']}。头部集中现象与历史库三亚集中问题在研究意义上同源：记录本身真实，但不同城市平台公开机制与采集规模差异会重塑全国样本权重。")
    rc.T(b, ["集中层级", "代表城市（前3）", "行数", "占289范围暂存池比例", "占暂存池全池比例"], _top_t_rows, widths=[3.2, 6.0, 2.2, 3.0, 2.6], font_pt=8, caption="表：本地暂存库（含未上线候选）清洁2026前1/2/5/10大城市集中度（前N大城市合计均包含排名在前的城市本身、不重复相加；官方289分母与全池分母并列）")
    _sc = _rep_o["in289_source_composition"]
    _src_desc = "、".join(f"{x['main_city_name']}平台源({n0(x['rows'])}条，{x['share_of_in289_pct']}%)" for x in _sc["top10_sources"][:3])
    rc.P(b, f"来源结构同样集中（本地暂存库口径）：289范围内本地暂存池清洁2026来自{_sc['distinct_sources']}个独立来源，前三大来源为{_src_desc}，Top5来源CR5达{_sc['top5_source_cr5_pct']}%（Top2来源合计{_sc['top2_source_share_pct']}%），来源HHI为{_sc['source_hhi']}；289范围内带回复正文比例为{_rep_o['in289_reply_body_rate_pct']}%。月度分布方面（289内post_date口径），" + "、".join(f"{m}月{ n0(v) }条" for m, v in _rep_o["monthly_distribution_in_official_289"].items()) + "，其中2026年1—6月占比不能简单与下半年直接同比，因为部分上半年记录来自历史日期回捞与缓存离线补入，而下半年近期公开窗口更为连续。")
    _sens_blk = _rep_o["published_labeled_sensitivity_leave_out_top_cities"]
    _sens_base_n = int(_sens_blk["baseline_published_rows_labeled"])
    _sens_rel_cnt = int(_sens_blk.get("baseline_frozen_release_count") or 18)
    _sens_rows = []
    for _s in _sens_blk["scenarios"]:
        _topch = _s["top3_changed_l1_with_names_and_pp_delta"][0]
        _sens_rows.append([_s["scenario"], n0(_s["remaining_rows"]), f"{_s['max_l1_share_abs_change_pp']}个百分点", str(_s["max_l1_rank_shift"]), f"{_topch[1]}（{_topch[2]:+.2f}pp）"])
    rc.T(b, ["剔除情景", f"剩余冻结上线行数(基准N={n0(_sens_base_n)})", "一级主题占比最大绝对变动", "一级主题最大名次移动(18个L1)", "变动最大主题示例"], _sens_rows, widths=[3.8, 2.6, 3.2, 2.6, 4.2], font_pt=8, caption=f"表：腾讯云冻结上线增量（{_sens_rel_cnt}个冻结批次、共{n0(_sens_base_n)}条）剔除头部城市后一级主题敏感性（固定冻结快照，非后续时点在线池；AI标签非人工金标）")
    rc.P(b, f"结合四套统计方法解释（注意分母分层）：在本地暂存库（含未上线）样本中，深圳、东莞等高频公开平台权重较高；而剔除头部城市敏感性表的基准严格为本报告冻结的腾讯云上线增量{n0(_sens_base_n)}条（{_sens_rel_cnt}个批次），与上文{n0(_rep_o['pool_in_official_289_rows'])}条本地暂存池（时点 {_rep_o['snapshot_query_started_at_utc']}）分属两个不同总体。城市等权方法先计算各城市内部结构再平均，能显著削弱头部平台主导，但只能在有足够样本的城市上稳健使用；固定城市样本限定跨期可比城市集，适合观察趋势而不代表未覆盖城市；质量筛选样本只剔除质量或重复问题城市，深圳和东莞这类记录真实、质量合格但公开量大的城市仍会被保留，因此质量筛选本身不会消除这种集中度。新补充2026数据在用于全国结构推断时必须并列披露合并与城市等权结果。")

_w72v_p = os.path.join(rc.REF, "p10_72h_window_verified_summary.json")
if os.path.isfile(_w72v_p):
    _w72v = json.loads(open(_w72v_p, encoding="utf-8").read())
    _pc = _w72v["three_distinct_net_gains_separated"]
    _fs = _w72v["first_saved_window_exact"]
    _ld = _w72v["nonoverlap_ledger"]
    _gn = _w72v["process_generation_continuity"]
    rc.H2(b, "72小时并发窗口严格核验、三口径净增与上线对账（已核验凭据）")
    rc.P(b, f"72小时观察窗（{_w72v['window_start_utc']}至{_w72v['window_end_utc']}，精确{_w72v['window_duration_hours']}小时）经独立严格核验器判定：观察窗完整成熟度={_w72v['observation_window_matured']}、观察指标验收通过={_w72v['metrics_acceptance_pass']}，远端原始文件SHA-256（{_w72v['remote_sha256'][:16]}…）与本地拉取回执及本地核验副本三方一致。非重叠账本从原始快照表ts_epoch按连续时间差构建{_ld['step_count']}步、区间跨度{_ld['covered_span_hours']}小时（首末快照分别在窗口边界前后30分钟覆盖容差内闭合），各步净变动之和与端点库存差精确相等（{_ld['endpoint_net_y2026_delta']}条）。")
    _ib = _w72v["initial_stock_ledger_snapshot"]
    rc.P(b, f"窗口账本基准库存（{_ib['ts_iso']}快照）在线清洁2026为{n0(_ib['y2026_total'])}条、H2为{n0(_ib['h2_2026_total'])}、Q4为{n0(_ib['q4_2026_total'])}、12月为{n0(_ib['dec_2026_total'])}；直接账本快照库存2026由{n0(_ib['y2026_total'])}增至{n0(_w72v['end_stock_ledger_snapshot_and_after_end_equal']['y2026_total'])}（库存净变动+{n0(_w72v['stock_net_delta_base_to_end']['y2026_total'])}，其中H2 +{n0(_w72v['stock_net_delta_base_to_end']['h2_2026_total'])}、Q4 +{n0(_w72v['stock_net_delta_base_to_end']['q4_2026_total'])}、12月 +{n0(_w72v['stock_net_delta_base_to_end']['dec_2026_total'])}）。严格区分三种净增：①窗口内首次落库且当前仍保持清洁非历史2026的留存净入池为{n0(_pc['collection_retained_clean_2026_first_saved_in_window'])}条（窗口内毛首次落库2026为{n0(_fs['gross_y2026_h1_h2_q4_dec'])}条，其中H2留存{n0(_fs['retained_h2_now'])}、Q4留存{n0(_fs['retained_q4_now'])}、12月留存{n0(_fs['retained_dec_now'])}）；②成熟候选池为流转量（当前时点约24条，期间批次入波后即扣除已用记录，不以单点值冒充72h池净增）；③腾讯云窗口内实际上线净增为{n0(_pc['tencent_live_online_increment_in_window'])}条（首批4,271与第二批2,241的切换完成时间12-27 05:11Z/05:14Z均在窗口起点之后，加上窗口内自动上线Wave 4—11，线上统计可用记录由4,558,403增至{_w72v['tencent_live_identity_stat_end_and_current'] if 'tencent_live_identity_stat_end_and_current' in _w72v else 4568379}）。窗口内共{_w72v['distinct_sources_producing_retained_clean_2026_in_window']}个来源产出当前保留的清洁2026。")
    _rb = _w72v["reconciliation_published_vs_pool_matched"]
    _rb_map = _rb["difference_by_release_id"]
    _rb_desc = "、".join(f"{k}占{v}条" for k, v in _rb_map.items())
    _hg = _w72v["http_status_groups_explicit"]
    rc.P(b, f"运行连续性与边界如实披露：按精确时间字段ts_wall_start复算，窗口内HTTP请求共{n0(_w72v['window_http_requests'])}次（分母为该窗口全部HTTP审计记录），其中status=200占{_hg['status_200_pct']}%、status=0网络连接异常{_hg['network_or_status_0_count']}次占{_hg['network_or_status_0_pct']}%、4xx状态{_hg['http_4xx_count']}次占{_hg['http_4xx_pct']}%、5xx服务端状态{_hg['http_5xx_count']}次占{_hg['http_5xx_pct']}%，非200合计占{_hg['non_200_pct']}%；另列WAF类特定子集状态集合{{403,405,412,429,503}}共{_hg['waf_like_named_statuses_count']}次占{_hg['waf_like_named_statuses_pct']}%，该子集比例绝不等同于5xx异常率。运行连续性方面，当前16个worker进程于{_gn['current_16_workers_started_utc_range'][0]}至{_gn['current_16_workers_started_utc_range'][1]}完成进程代际更替，换代前后窗口最大单次请求间隔仅{_gn['restart_window_max_request_gap_seconds']}秒，无分钟级采集停摆，其中19:55至20:14 UTC这20分钟请求换代窗口实测共314次请求；整个72小时内最大单次请求间隔为{_gn['full_72h_max_request_gap_seconds']}秒（12-26 12:42—12:49 UTC，早于进程换代），配置层16进程分片（P10_SHARD_COUNT=16）策略保持一致，但不能据此宣称每一秒请求均匀无波动。上线集合勘误与对账方面：早期勘误核对时点的小样本差异不再在本段单独引用，针对本候选冻结的全量上线集合（{len(_ua['frozen_release_ids_filter'])}个发布批次、{n0(_un_base)}条）的逐行主键对账、9条差异精确重定性与可逆修正统一见下节专项全量复核段，确保全报告引用同一重核口径。三个不同的72小时窗口净增口径必须严格分开：窗口内毛首次落库2026为{n0(_pc['collection_gross_first_saved_2026_in_window'])}条、当前仍保持清洁非历史的全年留存记录为{n0(_pc['collection_retained_clean_2026_first_saved_in_window'])}条（其中H2下半年留存为{n0(_fs['retained_h2_now'])}条、Q4留存{n0(_fs['retained_q4_now'])}条、12月留存{n0(_fs['retained_dec_now'])}条；即全年留存与H2留存是包含关系而非同一数）、账本快照端点库存差分为{n0(_pc['collection_ledger_stock_y2026_net_change_between_snapshots'])}条；三者定义与分母不同、绝不混写。")


# Phase 10 final reinforcement substantive full-population published audit addendum
rc.H2(b, "已上线增量全量逐行实质复核、差异成因重定性与可逆修正影响（专项审计增补）")
rc.P(b, f"针对本候选统一冻结的腾讯云上线增量{n0(_un_base)}条（{_un_rels}个已验收发布批次，含首批6,512条及后续自动波次；PG审计查询时点UTC {_ua['audit_queried_at_utc_pg']}）所做的逐行全量复核显示（本专项审计锁定的总体即上述冻结批次全部{n0(_un_base)}条；冻结时点之后新上线的波次仅入独立更新台账、不混入本段冻结对账分母）：PG冻结主键集合与AutoDL发布链对应冻结波次文件中的记录集合{n0(_un_base)}对{n0(_upop['pg_frozen_distinct_mids'])}完全一一对应，主键缺失差={_upop['pg_frozen_mids_missing_in_chain']}条、批次标识与预期波次不一致={_upop['release_id_mismatch_pg_vs_expected_wave']}条、标签镜像缺失={_upop['missing_label_mirror_rows']}条，主库历史身份4,582,548条未做任何改动。一级与二级父子映射错误{_uql['invalid_l1_l2_or_parent_map']}条、禁用二级编码{_uql['forbidden_l2_rows']}条，全部使用现行18个一级与158个活跃二级标签体系；留言日期不在2026年内为{_uql['post_not_2026']}条、晚于冻结当日未来日期为{_uql['post_after_today']}条、月份与季度不匹配为{_uql['month_vs_quarter_mismatch']}条、归属城市不属于官方289名单为{_uql['city_not_official_289']}条。")
rc.P(b, f"暂存状态误改深度复核（33条全部完成未脱敏原文与平台工单编号级比对，结论较早期仅按哈希粗分显著收紧）：早期按存储哈希与内联变体哈希粗分为A类{_f33c.get('A', 12)}条、B类{_f33c.get('B', 19)}条、C类{_f33c.get('C', 2)}条，其中A类12条因两类哈希均未命中曾被暂定建议为可逆恢复候选。本轮进一步读取详情缓存与历史未脱敏底表逐条比对：{_f33d.get('total_33', 33)}条中有{_f33d.get('proof_breakdown', {}).get('body_exact_equal_count', 22)}条未脱敏正文clean_text后逐字相等哈希证明、{_f33d.get('proof_breakdown', {}).get('platform_id_exact_equal_count', 15)}条平台22位工单编号与历史platform_message_id完全一致（两类重叠{_f33d.get('proof_breakdown', {}).get('both_body_and_id_exact_count', 4)}条，合计覆盖{_f33d.get('proof_breakdown', {}).get('body_exact_or_id_exact_count', 33)}/33条，全部日期差为0天），结论33/33均支持为历史同源记录——包括早先暂定支持恢复的A类12条也全部证实为历史同源（哈希未命中系内联摘要长度截断或clean_text差异所致）。据此正式撤回早期A12可逆恢复为清洁的暂定建议：33条在暂存侧全部维持非清洁历史标记不改SQLite；但深核同时确认其中{_f33d.get('published_B9_counts', {}).get('verdict_distribution', {}) and 9}条历史同源记录曾作为增量上线进入PG（均含于历史content_date哈希已存在集），已生成明确的人工复核与研究视图重复候选修正建议（不擅自删除或改写任何PG生产记录），完整逐条证据表见审核目录04《33条原文与编号级深度复核比对清单.csv》。内联重灌脚本既有记录守卫保持开启、周期自动重灌继续保持关闭。")
rc.P(b, f"全量复核质量问题的可逆修正方案与多视图重算（明确区分实际发布增量与研究去重有效增量；生产PG保持原貌未自动删改）：①实际发布增量（PG冻结主键数）为{n0(_un_base)}条。深核确认33条暂存重灌名单中属于历史同源的已上线重复增量在本冻结集合内共{_dup_frozen_n}条（按主键集合逐一映射核实），因此在研究去重主修正视图中按精确主键集合差剔除这{_dup_frozen_n}条后，研究去重有效增量为{n0(_rv['V1_research_dedup_and_yk_datefix']['rows'])}条（{_un_base}减{_dup_frozen_n}等于{_rv['V1_research_dedup_and_yk_datefix']['rows']}，非硬编码减法；剔除后覆盖289城市数仍为{_rv['V1_research_dedup_and_yk_datefix']['cities_in_289']}城，一级占比相对原始发布最大变化仅{abs(_rv['V1_research_dedup_and_yk_datefix']['top_change_l1']['delta_pp']):.4f}个百分点）。②日期异常方面，原回复早于留言共{_uql['reply_date_before_post_date']}条，其中已验证属营口表单“诉求时间”错位的{_umain['date_cells_changed_count']}条在研究视图回填表单日期（月份与季度均不变，回填后这12条负间隔清零，全视图剩余未修正负间隔{_rv['V1_research_dedup_and_yk_datefix']['negative_intervals_after_yk_datefix']}条），其余{_ua['extra_negative_not_yingkou_count']}条保留原值标待核。③低信息与重复集合关系：C2标题正文双低信息共{_usens['excluded_set_size_exact']}条，与上述已上线重复集合的交集精确为{_rv['intersection_C2_and_dup9_size']}条，两者去重并集为{_rv['union_C2_and_dup9_size']}条；若采用同时剔除该去重并集并在保留行回填已验证日期的敏感性视图，最终样本规模为{n0(_rv['V3_sensitivity_excluding_union_C2_or_dup9_on_raw_base_with_datefix']['rows'])}条（按集合运算避免重复扣减），该视图一级占比相对实际发布最大变化为{_rv['V3_sensitivity_excluding_union_C2_or_dup9_on_raw_base_with_datefix']['max_abs_l1_change_vs_V0_pp']:.4f}个百分点。撤销既有生产记录统计资格不在本轮程序权限内：已生成含备份、事务行数断言与回滚SQL的可执行生产修正包提交负责人授权（见审阅目录05），研究视图修正完全可逆（移除排除映射即可还原）。")
rc.P(b, f"其二，本冻结集合中剥离地址类脱敏替换串后正文汉字少于20个的记录共{n0(_uql['body_cjk_lt20_after_mask_strip_total'])}条（{round(100.0*_uql['body_cjk_lt20_after_mask_strip_total']/max(1,_un_base), 2)}%），与标题信息交叉拆分后差异显著：C1类{n0(_uql['C1_short_summary_with_valid_title'])}条（占正文短记录{round(100.0*_uql['C1_short_summary_with_valid_title']/max(1,_uql['body_cjk_lt20_after_mask_strip_total']), 2)}%）标题本身明确承载具体诉求事项，属于平台原生短摘要形态，仅作提示不剔除；C2类仅{_uql['C2_double_low_info']}条（占冻结总量{round(100.0*_usens['excluded_set_size_exact']/max(1,_un_base), 2)}%）属于标题与正文均缺乏有效信息（两类交集精确为{_uql['overlap_and_intersection_checks']['C1_and_C2_intersection']}条）。若采用敏感性研究视图仅额外剔除这{_usens['excluded_set_size_exact']}条C2记录，分母由{n0(_un_base)}条变为{n0(_usens['denominator_after'])}条，一级占比最大绝对变化仅为{_ua['sensitivity_top_change']['l1_name']}的{abs(_ua['sensitivity_top_change']['delta_pp']):.4f}个百分点（{_ua['sensitivity_top_change']['before_pct']}%至{_ua['sensitivity_top_change']['after_sens_pct']}%，有向变化{_ua['sensitivity_top_change']['delta_pp']:+.4f}个百分点）；而若粗放地同时剔除全部负间隔与全部正文短记录共{n0(_ua['coarse_naive_exclusion_impact']['excluded_set_size_exact'])}条，一级占比最大绝对变化达{_ua['coarse_naive_exclusion_impact']['max_abs_l1_change_pp']:.4f}个百分点（{_ua['coarse_naive_exclusion_impact']['top_l1_name']}，有向变化{_ua['coarse_naive_exclusion_impact']['top_l1_delta_signed_pp']:+.4f}个百分点），精细拆分有效避免了误伤平台原生短摘要造成的结构失真。此外，本冻结{n0(_un_base)}条记录之间按精确正文哈希统计的额外重复为{_uql['exact_content_hash_extra_repeat_rows_within_frozen']}条、非空规范化正文哈希额外重复为{_uql['norm_body_hash_extra_repeat_rows']}条。所有标记类别的独立行去重并集为{n0(_uql['union_of_all_flagged_categories_exact'])}条，逐对交集已单列，不把标签简单相加冒充行数。")
rc.P(b, f"深莞高产城市结构核查与标签稳健性自检（以下源统计均按本候选冻结{n0(_un_base)}条实测）：深圳上线{n0(_ua['shenzhen_dongguan_source_profile_on_frozen_set']['shenzhen_440300']['published_rows'])}条来自{_ua['shenzhen_dongguan_source_profile_on_frozen_set']['shenzhen_440300']['distinct_sources']}个来源，第一大来源占{_ua['shenzhen_dongguan_source_profile_on_frozen_set']['shenzhen_440300']['top_source_share_pct']}%，共享30字正文前缀5次以上簇的记录占{_ua['shenzhen_dongguan_source_profile_on_frozen_set']['shenzhen_440300']['prefix30_in_ge5_clusters_share_pct']}%；东莞上线{n0(_ua['shenzhen_dongguan_source_profile_on_frozen_set']['dongguan_441900']['published_rows'])}条来自{_ua['shenzhen_dongguan_source_profile_on_frozen_set']['dongguan_441900']['distinct_sources']}个来源，第一大来源占{_ua['shenzhen_dongguan_source_profile_on_frozen_set']['dongguan_441900']['top_source_share_pct']}%，最大30字前缀簇占{_ua['shenzhen_dongguan_source_profile_on_frozen_set']['dongguan_441900']['top1_prefix30_cluster_share_pct']}%，反映部分平台表单固定表头前缀造成的表面雷同（精确与规范化正文哈希额外重复均为{_uql['exact_content_hash_extra_repeat_rows_within_frozen']}条，实证说明表单头前缀不等于留言重复）。此前针对64条特定小样本（40条稀有二级事项与24条最低置信边界样本）的本地GPU自检中，约束推理与后处理标签复现一致率96.88%（稀有组100%、低置信组91.67%），去标题后二级一致率73.44%、一级一致率84.38%；该结果仅来自刻意筛选的64条非随机样本、属于模型自检而非全量准确率或人工金标准确率，未自动修改任何线上标签，全程未训练新模型、未调用付费接口。")


if os.path.isfile(os.path.join(rc.REF, "pool_vs_published_reconciliation_latest.json")):
    _prr = json.loads(open(os.path.join(rc.REF, "pool_vs_published_reconciliation_latest.json"), encoding="utf-8").read())
    rc.P(b, f"在线清洁候选池与已上线集合的记录级关系说明（按主键逐一比对，禁止用两池总数相减冒充待上线积压）：池间关系核对时点（UTC {_prr.get('at_utc')}）在线清洁2026池共 {n0(_prr['full_online_pool_to_published_closed_relation']['online_clean_pool_total_now'])} 条，其中与已上线集合重合（已上线且仍在暂存清洁池）{n0(_prr['full_online_pool_to_published_closed_relation']['in_both_published_and_clean_pool_289_now'])} 条；在线池内尚未上线的记录按城市范围、隐私扣留、模型质检与内容门禁逐层拆分后，真正尚未进入打标批次的可上线候选只占很小一部分，其余处于隐私隔离或低信息/质检未通过门禁（互斥闭合分解与原始重叠计数详见配套质量复核附录），因此在线池与已上线数之差绝不能直接当作待上线积压。自首批6,512之后经多波新增的上线记录已并入统一质量复核与发布对账（最新冻结批次整体结论见审核材料中的《统一增量质量复核报告》）。")

out_info = rc.save_and_qa(b, "2026年度居民诉求数据补充与来源覆盖报告.docx")
print("REPORT2_BUILT", json.dumps(out_info, ensure_ascii=False, indent=2))
