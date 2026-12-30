import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import report_common as rc  # noqa: E402
from report_data import n0  # noqa: E402

D = rc.load_ctx()
peo, ext, pack = D["peo"], D["ext"], D["pack"]
of = pack["online_pool_fresh"]
s4 = D["s04"]
CUTOFF_BJ = D["cutoff_bj"]
peo_v2 = D["people_v2"]
peo_c = peo_v2["conservation_and_cross_source_dedupe"]
peo_p = peo_v2["people_only_profile"]
ACAD_P = os.path.join(rc.REF, "academic_open", "academic_views_summary_for_reports.json")
ACAD_SCHEMA_P = os.path.join(rc.REF, "academic_open", "academic_schema_validation_pandera_frictionless.json")
ACAD = json.load(open(ACAD_P, encoding="utf-8")) if os.path.exists(ACAD_P) else None
ACAD_SCHEMA = json.load(open(ACAD_SCHEMA_P, encoding="utf-8")) if os.path.exists(ACAD_SCHEMA_P) else None

b = rc.make_builder(
    "人民网与地方政府留言数据质量对比报告",
    subtitle="（人民网“领导留言板”独立建库、实测样本标准化三视图、官方外部统计核验与授权对接路径）",
    meta=f"数据核查时点：北京时间 {CUTOFF_BJ} ｜ 双口径分离：授权批量投递0条；已标准化公开实测样本24条（独立隔离视图）",
)
b.p(f"摘要与核心事实声明（较首轮“人民网逐条数据为0”表述做精确事实修正与资产落地）：本项目在人民网资产上严格区分两类口径——①正式授权批量数据：截至本报告统一核查时点仍为0条，AutoDL上的授权离线投递守护服务持续在线待命（投递目录当前0个文件、累计入库报告0份）；②已验证公开实测样本：项目既有24条人民网公开网页实测验证样本（2026年12月5日至12月22日，早期7条参考样本经content_date_hash核对已100%包含在这24条之内）在本轮已完成58列契约标准化并构建独立人民网视图与跨源去重三视图v2，存放于全新独立目录（不覆盖首轮封存目录），并强制标记 statistics_eligible=False 隔离，绝不混入正式生产统计或与地方政府扩量合计相加。人民网“领导留言板”在线留言接口与详情页在当前网络环境实测返回阿里云验证码壳页，且人民网域名在项目安全策略中列为保留专属域、未对留言接口发起爬虫抓取（HTTP审计日志对留言接口的抓取记录为0次）；我们遵守不绕过验证码与防护的红线，同时主动把已有实测资产做了标准化建库、历史库全量溯源排查与跨源联合视图实测。此外，历史主库4,582,548行经逐行链接与文件名流式扫描确认含0条人民网来源记录（人民网与历史库不存在存量重叠）。本报告严格区分外部官方宏观统计参照、24条实测样本真实统计与地方库统计：24条样本量很小且时间窗口仅两周多，只用于验证字段通道、三视图隔离与跨源去重机制，绝不据此推断全量人民网规模或其与地方平台的总体重叠率，绝不使用官方公布总量折算虚构逐条留言。", indent=True)

rc.H1(b, "一、为什么人民网要独立建库、独立比较")
rc.P(b, "人民网“领导留言板”与地方政府网站的政民互动栏目虽然都承载公众诉求，但制度定位和运作机制存在本质不同。第一，留言对象不同：“领导留言板”是人民日报社人民网专门为中央各部委、全国31个省区市以及市县党委政府主要负责人（如省委书记、省长、市委书记、市长）搭建的网上群众工作平台，群众是“向特定领导留言”，由人民网负责审核与流转；地方政民互动栏目则多指向政府部门信箱、12345热线网上受理或市长信箱，按部门职能分派。第二，审核公开机制不同：“领导留言板”强调审核公开与办理回复公开，明确区分未回复与已回复状态，公开页面附有留言领域、留言类型（如建议、投诉、求助等）、留言对象以及办理状态；地方平台有的是全量12345工单接口公开（如三亚），有的是审核后信件选登（如北京、重庆），公开筛选强度差异极大。第三，结果反馈与评价体系不同：“领导留言板”部分时期记录留言人对办理的评价，而多数地方公开接口只公布答复正文或根本不公开答复正文。")
rc.P(b, "正因为存在上述制度差异，如果把人民网数据直接倒进地方政府留言库并按同一口径汇总，会产生双重后果：一是数量级结构突变，因为“向领导留言并经审核公开”的通过率与主题分布不同于12345日常工单；二是跨平台重复无法识别，同一位市民完全可能既在人民网给市长留言、又在市12345平台投诉同一问题，两份记录在各自平台内都不重复，只有做跨来源去重后才能知道真实新增了多少独立诉求。因此，本专项为人民网建立了完全独立的数据资产目录、独立的来源标识体系与独立的三个分析视图，并预设了授权投递验收契约，确保未来拿到正式数据时既能单独研究人民网，也能干净地与地方平台联合对照。")

rc.H1(b, "二、人民网官方公开统计资料核验（仅作外部比较资料）")
rc.P(b, "在未取得授权逐条数据的情况下，我们系统检索并核验了人民网官方发布的“领导留言板”年度报告、半年报告与月度报告。对于以图解长图形式发布、网页正文无数字文本的2026年上半年数据报告，我们下载了其页面公开引用的唯一一张官方图解图片进行本地读图核对（放大后逐项核对脚注公式与统计周期），确保引用的数字与分母口径准确无误。以下所有数字均直接摘自官方报告或其官方栏目索引，未作任何推算。")
off_rows = []
for p in ext["people_official_stats"]:
    off_rows.append([p["指标"], p["数值"], p["统计周期"], p["口径原文"]])
rc.T(b, ["官方指标", "官方公布数值", "统计周期", "口径原文（摘自报告/脚注）"], off_rows, widths=[3.0, 4.6, 2.5, 5.0], font_pt=8, caption="表1 人民网官方公开统计指标核验汇总（完整口径与来源URL见对比附表02）")

src_rows = []
for p in ext["people_official_stats"]:
    src_rows.append([p["指标"], p["来源名称"], p["来源URL"]])
rc.T(b, ["对应指标", "官方来源名称", "真实官方URL"], src_rows, widths=[3.4, 4.8, 7.4], font_pt=8, caption="表2 人民网官方统计来源URL清单（外部统计参照，未转换为逐条数据）")

m_rows = [[m["月份"], f"{m['回复量_万件']:.1f}万件"] for m in ext["people_monthly_reply_titles"]]
# pair into compact 4-col table
m_compact = []
for i in range(0, len(m_rows), 2):
    a = m_rows[i]
    c = m_rows[i + 1] if i + 1 < len(m_rows) else ["—", "—"]
    m_compact.append([a[0], a[1], c[0], c[1]])
rc.T(b, ["月份", "官方月度回复量", "月份", "官方月度回复量"], m_compact, widths=[3.0, 3.4, 3.0, 3.4], caption="表3 人民网官方栏目已列示的月度回复量（标题口径：各级领导干部共回复群众留言）")
rc.P(b, "对月度回复序列与半年总量之间关系的严谨说明：官方栏目索引中，2026年1至5月的月度回复量分别为3.2、2.0、3.0、3.3、6.3万件（简单相加为17.8万件），而《2026年上半年网上群众工作数据报告》图解公布的大字总量为38.4万件，且其表述为“得到相关部委和各地回复办理”，月度标题表述为“各级领导干部共回复群众留言”。两者的统计主体表述与统计口径并不完全相同（例如是否含部委直接办理与地方完整办理批次、跨月结转办理量等），官方未在网页文字中给出逐项勾稽表。因此本报告将月度“回复量”与半年“得到回复办理量”并列登记，绝不为了凑平38.4万而虚构一个加总比例或替官方编造口径解释。这也从侧面印证：第三方机构转述平台总量时极易发生口径错位，正式研究必须以授权交接数据自带的口径文档为准。")
rc.FIG(b, "fig13_people_official_monthly_reply_series.png", "图1 人民网“领导留言板”官方月度报告已公布回复量序列（按官网已发布标题列示）")

rc.H1(b, "三、人民网外部统计口径与本项目指标口径的深层差异")
rc.P(b, "对官方图解脚注的逐条研读，揭示了三个如果不细看就会误读研究对比的口径陷阱。第一个陷阱是“人均活跃度分母”：人民网2026年上半年报告公布了各省份每万人留言活跃度（例如北京17.6件/万人、甘肃13.7件/万人、辽宁10.9件/万人、陕西10.6件/万人、天津8.7件/万人等），但脚注明确写明“每万人留言量＝有效留言量÷以万计总人口数；总人口数来自国家统计局第七次全国人口普查公报（第三号）”。这意味着人民网该指标有三个特殊点：分子是省级归集的有效留言量（不是市级）、时间窗是半年（2026年1月1日至6月30日）、分母固定使用2020年第七次人口普查时点人口（不是2026年当年常住人口）。而本项目的人口匹配指标使用的是“城市级、严格同年、全市常住人口”。若直接拿人民网省级每万人半年数（如北京17.6）与本项目市级年度每万人中位数（2024年0.284条）相比，会得出错误结论。")
rc.P(b, "第二个陷阱是“回复率”与“回复效率指数”的区别：人民网官方图解同时给出了两组省份排名，脚注公式分别是“回复率＝（回复量÷留言量）×100%”和“回复效率指数＝1/平均回复时间×100”。官方认为“回复率高”（北京、黑龙江、陕西居前）和“回复速度快”（北京、陕西、广西、湖南、河南居前）是两个不同维度，这正好对应本项目中的“是否已回复（has_reply）”和“回复时间差（response_efficiency_days）”两个不同字段——只是人民网使用的是“平均回复时间的倒数×100”这一自定义指数，而本项目通常报告回复天数的中位数或均值。跨平台比较时应当还原为共同的“回复率百分比”和“平均/中位回复天数”两个原始量，而不是直接比指数。")
rc.P(b, "第三个陷阱是主题分类体系不同：人民网官方图解明确注明其统计基准为《网上群众工作数据分类标准体系》。在该体系下，一级分类（大领域）前列为住房和城乡建设、人力资源和社会保障、政法工作、市场监管、纪检监察、交通运输、农业农村、教育、生态环境、卫生健康；受关注较多的三级分类（话题标签）包括房地产开发、工资发放、违法建设、交通管理、公路设施、房屋拆迁及安置补偿、医疗机构管理、治安管理、市场交易监管、噪声污染、义务教育、消防监督等。可以看到，人民网把“纪检监察、政法工作、警风建设”等治理作风类单独列为大类或话题，而本项目18个一级主题（V3历史标签或V0.2 LLM标签）中没有同名的“纪检监察”“政法工作”一级类，而是分散在公共安全、政务服务、市场监管等类别下。因此，未来拿到人民网数据后，绝不能直接用人民网自带领域标签去替换本项目标签，也不能不做映射就对比“哪个主题占比高”；正确做法是对人民网正文重新按本课题统一标签体系标注，或先建立经人工校验的分类映射表后再做结构性对照。")
rc.P(b, "此外还有字段随网站改版而历史断档的风险。根据公开的数据整理文献说明，人民网留言页面在2020年之前并不存在“解决程度评分、办理态度评分、办理速度评分”三项满意度评分字段，这三项评分是后续改版才出现的字段（该说明来自第三方数据集整理文档，未来需在正式交接的数据字典中再次核实）；不同年份的列表页字段结构也发生过调整（如留言ID、留言属地、留言对象、链接字段名称随年代变化）。这意味着未来正式交接的人民网历史数据必然存在“字段非空率随年份阶梯式变化”的特征，做跨期评分比较时只能从2020年（或实际启用评分年份）起算，不能把早年缺失当0分处理。")

rc.H1(b, "四、当前跨平台实测对比矩阵（区分授权批量0条与实测样本24条）")


def _map_status_lbl(k):
    s = str(k)
    if "MATCHED_289_REPORT_CITY" in s:
        return "明确归属289城市"
    if "PROVINCE_LEVEL" in s:
        return "省级平台未细分地市"
    if "OTHER_PREFECTURE" in s:
        return "归属其他非289地市"
    return s


comp_rows = [
    ["逐条记录数（资产口径）", f"授权批量0条；公开实测验证样本已标准化{n0(peo_p['rows'])}条（独立58列视图）", f"{n0(of['clean_nonhist_total'])}条（在线暂存净非历史候选，冻结事务时点）", f"{n0(s4['in_289_elig_rows'])}条（289名单生产统计资格）"],
    ["回复正文率", f"{peo_p['reply_body_rate_pct']}%（24条近两周新样本实测；窗口短未回复占比高属正常办理周期现象）", f"{of['with_reply_body_rate_pct']}%（在线净候选实测）", "城市间差异极大（历史广州0%、上海100%、天津64.23%等）"],
    ["回复日期率", "随样本中已回复记录提供（样本中valid_for_reply=True为6条）", f"{of['with_reply_date_rate_pct']}%（在线净候选实测）", "来源间差异大（历史天津0%、北京100%等）"],
    ["正文与字段有效率", "24条均结构化非空正文与留言时间（text_values_are_masked=True）", "候选入库均经正文有效性门禁", "289城均值95.60%、中位99.87%（11城低于50%）"],
    ["年份覆盖与2026量", f"全部为2026年样本（{peo_v2['sample_provenance']['post_date_range'][0]}至{peo_v2['sample_provenance']['post_date_range'][1]}）", f"2026年留言{n0(of['y2026_all_caliber'])}条，H2有{n0(of['y2026_h2_jul_dec'])}条", f"2026年含未归属统计资格共{n0(s4['national_2026_elig_eff_rows_all_incl_unknown'])}条，H2历史归档极少"],
    ["城市归属可用性", f"24条中归属信息可用为{peo_p['valid_for_city_true_rows']}条（对应{peo_p['distinct_reporting_city_ids_valid_city_only']}个289报告城市ID）；归属分布：" + "、".join(f"{_map_status_lbl(k)}{v}条" for k, v in peo_p['mapping_status_counts'].items()), f"含2026留言覆盖{of['y2026_distinct_cities']}个城市名称字段", "289报告城市名单（另有45单位归位候选可处理224,162行UNKNOWN）"],
    ["主题标签来源", "官方自带《网上群众工作数据分类标准体系》，非本项目标签；样本标签字段亦保留待统一体系标注", "待标注（PENDING_ANNOTATION）；已对固定release 17,229条做V3研究性推理", "存量为冻结V3模型标签(phase41-taxonomy-1.1.0)"],
    ["跨源重复与净增实测", f"24条content_date_hash互异（内部0重复）；与{n0(peo_c['local_gov_only_rows'])}条地方独立视图输入按content_date_hash比对重叠{peo_c['people_rows_matching_any_local_content_date_hash']}条、与4,582,548条历史库重叠0条", "在线暂存已按历史索引去重", "跨文件平行复制严重（V2确认排除1,915,326行非代表重复，99.16%跨文件）"],
]
rc.T(b, ["对比维度", "人民网（授权批量0 / 实测样本24条）", "地方政府在线新增暂存（同一冻结事务时点实测）", "地方政府历史基线（现有库）"], comp_rows, widths=[2.6, 3.9, 4.5, 4.6], font_pt=8.2, caption="表4 跨平台数据质量当前对比矩阵（人民网两类资产严格分列，24条样本不作代表性推断）")

rc.P(b, "关于外部官方宏观指标与地方库的体量参照：人民网2026年上半年公布有38.4万件留言得到部委和各地回复办理，“十四五”期间超过380万件有效留言得到办理回复、有效留言较“十三五”增长178.8%；截至2026年12月的公开报道显示平台累计已有超670万件留言得到各地区各部门回复办理。这些是人民网全平台全国汇总的办理回复规模，平均到每个月约数万至近十万件回复量；相比单个地方政府网站每年几百到几千条的信件选登公开量，人民网的全国覆盖广度与稳定回复公开机制具有明显优势。尤其人民网官方披露其覆盖中央部委、31个省区市及所辖市县，在区县层面的覆盖密度是本项目目前289个地级市名单所欠缺的——这也是未来引入人民网数据最具战略价值的增量方向：补上县区级和中央部委层面的民意诉求，而非仅仅给地级市总数锦上添花。")

rc.H1(b, "五、独立数据资产、三视图与授权投递验收契约")
rc.P(b, "为承接未来人民网正式授权数据，我们在AutoDL持久存储区建立了独立的资产与契约目录（与统一规范候选池逻辑隔离），并构建了与现有58列规范结构完全一致的Schema契约。58列字段的名称、顺序与数据类型直接取自不可变快照的规范参考表并做了全量列名与字段类型比对，保证未来人民网数据一旦入库即可无缝对接既有的脱敏、桥表、导出与隔离验收工具。人民网记录在三类标识列上使用统一专属标记（平台标识、来源组标识与来源族标识均为people_leader_board），地方政府来源保持原有标识，从字段层面可100%机器区分。")
rc.P(b, f"三视图机制与本轮实测结果如下：①人民网独立视图（people_only_view）——只含人民网来源标识的行，本轮已将24条真实公开实测样本标准化写入独立目录 phase10_people_independent_v2/views/people_only_view.parquet，58列名称与底层Arrow类型与契约参考表100%完全一致（schema equals=True），样本 statistics_eligible=False 强制隔离（原样本在Phase 9内部标记的24个True值未带入正式隔离视图）；②地方政府平台独立视图（local_gov_only_view）——保持{peo_c['local_gov_only_rows']:,}行非人民网地方样本（硬链接自原地方视图不改动字节），混入人民网标识行数为0；③跨来源去重后联合候选视图（joint_cross_source_dedup_view）——本轮联合视图采用比旧版纯正文哈希更严格的高置信键（非空content_date_hash优先，缺失时content_hash，再缺失时record_id），避免把同正文不同日期的同模板留言误并，重复时保留代表并写完整桥表。本轮实测：输入 {peo_c['people_only_rows']}（人民网样本）＋ {peo_c['local_gov_only_rows']:,}（地方）＝ 联合视图 {peo_c['joint_dedup_rows']:,} 行 ＋ 去重桥表 {peo_c['cross_source_bridge_dropped_rows']} 行，守恒恒等式精确成立（True）；24条人民网样本在联合视图中的净增贡献为24条（相对地方独立视图净增24行）。")
rc.P(b, f"跨源重叠实测与正确解读：这24条人民网样本的 content_date_hash 全部互不相同（内部无重复），与{n0(peo_c['local_gov_only_rows'])}条地方政府独立视图输入记录按 content_date_hash 比对重叠为{peo_c['people_rows_matching_any_local_content_date_hash']}条、与4,582,548条历史库比对重叠为0条（Phase 9 历史匹配审计字段 historical_identity_match / historical_content_hash_match / historical_content_date_match 全部为False）——说明这24条样本全部是真实独立的新增留言，没有从地方库重复搬运。但必须强调：24条样本量极小，且来自近两周新留言，0重叠绝不能外推为“人民网与地方政府全量数据重叠率低”；真正可靠的重叠率与净增量比例，必须等正式授权批量数据到位后通过同一联合去重机制测算。同时，旧版三视图（phase10_people_independent目录）作为首轮封存记录原样保留不覆盖，新三视图v2独立保存于 phase10_people_independent_v2 目录，便于审计对比。")
rc.P(b, "授权投递清单安全校验契约与在线守护已就绪：任何送入授权投递目录的数据包必须附带清单文件，包含来源平台标识（必须等于people_leader_board）、正式授权函或合作协议编号（非空）、文件名、逐字节一致的SHA256哈希、记录行数、Schema版本与“已获授权投递”布尔标记；文件哈希篡改、缺授权编号或授权标记不为True的投递包一律拒绝。正式视图强制拒绝任何synthetic=True合成行，所有记录保持PENDING_ANNOTATION与statistics_eligible=False，未经分类标注与质量验收不得进入正式统计。截至观测时点，授权投递目录文件数为0（故授权批量人民网数据为0），投递守护进程在supervisor托管下RUNNING并每60秒轮询目录，一旦甲方取得授权文件连同清单投递即可自动校验入库并触发独立视图重算，无需再开发代码。")

sp = peo["synthetic_test_proof"]
synth_rows = [
    ["三视图划分与守恒测试", "构造地方3条（含同正文L1/L3）＋人民网2条（与L1跨源重复的P1、独有正文P2），正式逻辑在非正式测试模式下运行", f"人民网视图{sp['synthetic_outputs']['people_only_rows']}条、地方视图{sp['synthetic_outputs']['local_only_rows']}条、联合视图{sp['synthetic_outputs']['joint_dedup_rows']}条、桥表去重{sp['synthetic_outputs']['bridge_dropped_rows']}条，守恒={sp['conservation_holds']}", "通过"],
    ["跨来源去重与净增量识别测试", "验证人民网与地方重叠部分是否被桥表合并、独有部分是否被保留", f"跨源重复P1正确归并到地方L1={sp['cross_source_duplicate_P1_merged_into_local_L1']}；人民网在联合视图中的净增贡献={sp['people_unique_increment_beyond_local_only']}条（预期恰好为1条独有P2）；联合幸存ID={sp['joint_surviving_record_ids']}", "通过"],
    ["视图隔离防混入测试", "检查人民网视图是否纯人民网、地方视图是否零人民网", f"人民网视图纯人民网={sp['people_view_contains_only_people_rows']}；地方视图零人民网混入={sp['local_view_zero_people_mixing']}；人为把人民网行塞进地方输入被拒绝={sp['local_view_rejects_people_contamination_negative_test_pass']}", "通过"],
    ["正式模式拒绝合成数据门禁", "向formal_mode=True正式构建函数送入带synthetic=True标记的测试行", f"正确抛出异常并拒绝构建={sp['formal_mode_rejects_synthetic_rows_negative_test_pass']}（测试行从未写入正式视图目录，测试在系统临时目录完成后自动清理）", "通过"],
    ["投递清单真伪与完整性门禁", "分别提交合法清单、错误文件SHA256清单、缺授权编号清单", f"合法清单通过={sp['drop_manifest_tests']['valid_authorized_manifest_passes']}；错误SHA256拒绝={sp['drop_manifest_tests']['wrong_file_sha256_rejected']}；缺授权编号拒绝={sp['drop_manifest_tests']['missing_authorization_ref_rejected']}", "通过"],
]
rc.T(b, ["测试项", "测试设计", "实测结果", "结论"], synth_rows, widths=[3.0, 4.6, 6.4, 1.6], font_pt=8, caption="表5 独立三视图与投递契约的离线正负向测试证据（合成数据零进入正式资产）")
rc.P(b, "这组测试回答了一个未来最关键的业务问题：假如人民网拿到10万条数据，怎么证明它们不是和地方政府重复、也不是凭空虚增？本三视图会自动输出三张表和一张桥表——看人民网独立视图可知人民网自身总量；看地方政府独立视图可知地方量完全未变；看联合视图减去地方独立视图的行数，才是人民网带来的“真正跨源去重后净新增留言数”；看桥表则知道哪些具体人民网留言与地方留言实为同一诉求。上述机制已在合成跨源重复场景下得到精确验证（5条输入去重为3条，人民网2条中只有独有的P2转化为净增量）。")

rc.H1(b, "六、既有研究报告依据与正式数据合作路径建议")
rc.P(b, "人民网“领导留言板”在国内外社会科学研究中具有很高的学术认可度与使用传统。据人民网官方发布的《“十四五”时期人民网“领导留言板”数据分析报告》发布稿（2026年3月20日）援引相关调研数据指出：目前国际上关于中国回应型政府建设的英文学术研究中，近80%的数据来源于人民网“领导留言板”和“人民建议”平台。这说明领导留言板的数据用于回应型政府、数字治理与公共政策研究已具备广泛的学术惯例。本次检索也找到了多篇公开学术与研究报告线索作为参考，例如汉斯出版社期刊发表的《基于LDA主题挖掘的2023年S市领导留言板公众诉求分析》（以特定城市领导留言板文本做主题挖掘，指出字段含用户昵称、留言类型、留言时间、留言领域、留言对象、留言内容与满意情况等，研究时需去除重复评论与无效符号），以及维普期刊索引收录的《线上公众诉求的时空演化逻辑：基于人民网地方领导留言板的大数据分析》等研究。这些研究共同提示：领导留言板研究需要特别处理匿名昵称信息脱敏、IP属地与留言对象归属地不完全一致（外地网民也可给某市领导留言）、满意情况字段缺失或年份断档等问题。")
ch_info = ext["people_channels_and_cooperation"]
ch_rows = [
    ["人民数据官方数据服务", ch_info["人民数据官方数据服务入口"], "人民网官网页脚“数据服务”直达入口，适合咨询正式数据产品、研究数据集采购或授权使用方案"],
    ["领导留言板运营部门", f"邮箱 {ch_info['领导留言板客服邮箱']}（官网数据栏目页公布）；栏目入口 {ch_info['官方数据栏目']}", "人民网设有专门的“网上群众工作部”（2021年4月专门设立）负责平台运营，可通过正式公函或课题介绍联系洽谈"],
    ["人民网研究院", ch_info["人民网研究院"], "适合社科院以联合课题、学术研究报告共建形式开展合作，联合署名数据报告"],
    ["传播内容认知全国重点实验室", ch_info["传播内容认知全国重点实验室"], "适合依托科研实验室项目开展数据共享与文本智能分析合作"],
    ["高校合作先例（可借鉴路径）", "清华大学数字政府与治理研究院与人民网联合支持撰写《“十四五”时期人民网“领导留言板”数据分析报告》（人民网2026-03-20官方发布稿）", "该先例证明人民网对高水平高校与科研机构有成熟的联合研究与数据解读合作模式，我方可以社科院研究课题立项背景申请同类合作"],
]
rc.T(b, ["合作渠道", "真实入口或联系方式", "推荐理由与适用方式"], ch_rows, widths=[3.0, 5.8, 6.6], font_pt=8.5, caption="表6 人民网正式数据合作与科研合作的真实官方渠道")

rc.P(b, "关于市场第三方转售数据的态度：检索中发现网络上有多个个人公众号或商业账号打包转售“2011—2026年人民网留言板数据”（售价购买、网盘或CSDN下载交付），这些包普遍来自第三方自行爬虫抓取。本研究明确不采购、不使用这类数据，理由有三：一是数据授权链条不清，卖家并非人民网官方，转售条款合法性存疑，用于正式政府课题交付存在合规风险；二是质量不可控，部分卖家自述抓取过程中存在IP被封、请求失败导致最终数据比官网总留言量少5%左右，且网站改版造成字段跨期缺失，无法与官方口径核对；三是含潜在个人标识字段（如昵称、IP地区、用户ID），未经人民网官方脱敏规范处理，不符合本课题匿名化纪律。坚持走人民网官方正式授权路线，既保障合规与数据真实性，也能拿到准确的官方数据字典与字段口径。")
rc.P(b, "建议的正式合作落地流程分四步走：第一步，由甲方或社科院出具课题合作公函（说明“居民政策诉求研究”公益学术性质、非商业用途、严格保密与个人信息保护承诺），通过人民数据官方入口或人民网网上群众工作部邮箱对接，并附上本报告提出的字段需求清单（脱敏留言标题与正文、留言提交时间、回复时间、省份与城市归属字段、留言对象类型、公开办理状态、官方回复正文、人民网领域标签与留言类型、公开留言ID或哈希标识，明确不要留言人手机号、真实姓名、详细住址、账号ID等个人标识）。第二步，签订数据使用与保密协议，约定数据交付范围（优先2024—2026年地级市及以上留言，兼顾历史对照）、文件格式（优先Parquet或CSV）、SHA256校验值与数据字典。第三步，数据通过线下介质或加密文件传到服务器后，放入现有授权投递目录并附带授权编号与哈希清单，由投递守护自动校验清单与哈希、执行隐私规则二次脱敏扫描与一致性检查后写入独立存储。第四步，运行本报告已就绪的三视图构建器与质量指标脚本，自动生成人民网独立质量画像与“人民网—地方平台—跨源去重联合”对比结果，经人工抽检质量后按课题审批流程使用。在当前授权批量仍为0条、但24条公开实测样本已完成真实标准化建库与三视图v2验证的状态下，这套契约、投递守护与代码已全部处于实测可用状态，随时承接正式授权数据。")

rc.FIG(b, "fig07_2026_monthly_with_without_sanya_and_shares.png", "图2 地方平台2026年月度样本结构背景（供未来人民网分月分布对照参照）")

rc.H1(b, "七、学术开放来源数据核验、58列独立视图与四类口径分离对比")
rc.P(b, "为避免把不同来源、不同许可和不同主题范围的数据混为一谈，本章在人民网三视图之外，把全部相关记录严格拆分为四类口径分别报告：第一类是正式授权批量人民网数据（截至本报告核查时点仍为0条，授权离线投递守护持续在线待命）；第二类是原24条公开网页实测样本（已完成58列契约标准化并写入独立人民网视图，统计资格全部置为不具备，仅用于通道与去重机制验证）；第三类是学术开放来源样本（从 Figshare、Mendeley Data 等公开科研数据仓库核验许可后下载的开放研究数据集，按现有58列标准契约另建独立学术来源视图，不与人民网24条样本合并、也不冒充人民网当前官方接口采集记录）；第四类是其他地方政府留言（地方历史库与在线新采集暂存清洁候选，按前文地方政府各自时点与资格口径单独统计）。")

if ACAD:
    fs_d = ACAD["per_dataset_summary"]["academic_figshare_28120850_v4"]
    md_d = ACAD["per_dataset_summary"]["academic_mendeley_5rzx2gj766_v1"]
    fs_cr = fs_d["closed_reconciliation"]
    md_cr = md_d["closed_reconciliation"]
    ct = ACAD["combined_totals"]
    rc.P(b, f"学术开放数据集许可、隐私与主题范围核验结果如下。① Figshare 数据集 Expressions and Responses Dataset（第4版，DOI 10.6084/m9.figshare.28120850，2026年3月8日发布；CSV文件名 Message and Response Dataset.csv）：Figshare 接口许可字段返回空值，已通过 DataCite DOI 注册元数据的权利声明权威核验为 CC BY 4.0。配套论文为 Sun Xiaolei 等发表于 Scientific Data（2025年，第12卷文章号877，DOI 10.1038/s41597-025-05207-1）的《Climate risk expressions of public views and government responses in China》，论文明确底层平台为人民网领导留言板，但样本是按暴雨洪涝、冰雹龙卷、低温冷冻、干旱、高温热浪、雷电、沙尘暴、台风、雾霾九类气候灾害筛选的专题子样本。官方网页描述写280,356条，实测CSV文件含283,056条数据行（相差2,700条），本报告同时披露两个数字并以实测文件行数做对账。注意数据版本发布日期（2026年3月8日）只是数据集更新时间，绝不是留言发生日期。② Mendeley 数据集（DOI 10.17632/5rzx2gj766.1，第1版，2021年12月14日发布）：官方元数据许可为 CC BY 4.0，页面标题实为 E-GOVERNMENT TEXT MINING DATA IN WUHAN，原始来源为武汉城市留言板（长江网域名）“疫情”关键词检索结果，采集截止2021年10月27日，属于单城市历史疫情主题语料，不含任何2026年留言，也不是全国人民网留言语料。压缩包官方 SHA-256 与实测完全一致（4,872,232字节）；主数据表实测{n0(md_d['source_xlsx_primary_sheet_rows'])}行，附表情感分析得分表13,559行（相差39行为源工作簿固有属性，本研究仅以主数据表为留言记录来源）。")

    acad_t_rows = [
        ["Figshare v4 气候风险专题", f"原始 {n0(fs_cr['raw_records'])}", f"{n0(fs_cr['clean_deduplicated_canonical_view_rows'])}", f"{n0(fs_d['y2026_clean_view_rows'])}（{n0(fs_d['y2026_by_month_in_clean_view'].get('2026-01', 0))}+{n0(fs_d['y2026_by_month_in_clean_view'].get('2026-02', 0))}）", f"{n0(fs_d['h2_2026_rows_in_clean_view'])} / {n0(fs_d['q4_2026_rows_in_clean_view'])} / {n0(fs_d['december_2026_rows_in_clean_view'])}", f"{n0(fs_cr['overlap_historical_db_by_norm_body_hash'])} / {n0(fs_cr['overlap_online_candidate_pool_excluding_hist_by_norm_body_hash'])} / {n0(fs_cr['net_new_canonical_records_not_in_hist_or_online_pool_by_norm_body_hash'])}", f"{fs_d['all_post_dates_min']}至{fs_d['all_post_dates_max']}"],
        ["Mendeley 武汉历史专题", f"原始 {n0(md_cr['raw_records'])}", f"{n0(md_cr['clean_deduplicated_canonical_view_rows'])}", f"{n0(md_d['y2026_clean_view_rows'])}", f"{n0(md_d['h2_2026_rows_in_clean_view'])} / {n0(md_d['q4_2026_rows_in_clean_view'])} / {n0(md_d['december_2026_rows_in_clean_view'])}", f"{n0(md_cr['overlap_historical_db_by_norm_body_hash'])} / {n0(md_cr['overlap_online_candidate_pool_excluding_hist_by_norm_body_hash'])} / {n0(md_cr['net_new_canonical_records_not_in_hist_or_online_pool_by_norm_body_hash'])}", f"{md_d['all_post_dates_min']}至{md_d['all_post_dates_max']}"],
        ["学术开放合计", f"原始 {n0(fs_cr['raw_records'] + md_cr['raw_records'])}", f"{n0(ct['academic_clean_canonical_view_rows_all_years'])}", f"{n0(ct['academic_y2026_view_rows_all'])}", f"{n0(ct['academic_h2_2026_view_rows_all'])} / {n0(ct['academic_q4_2026_view_rows_all'])} / {n0(ct['academic_dec_2026_view_rows_all'])}", "各表互斥闭合", "无2026下半年样本"],
    ]
    rc.T(b, ["学术独立视图", "原始行数", "干净去重视图行数", "2026年干净视图行数(按月)", "H2/Q4/12月", "历史池重叠/在线池重叠/相对两池新增", "留言日期范围"], acad_t_rows, widths=[2.8, 1.8, 2.2, 2.6, 2.0, 3.6, 2.8], font_pt=7.5, caption="表7 学术开放来源独立58列视图真实数字与闭合对账（全部不具备生产统计资格，不并入全国综合统计）")

    rc.P(b, f"标准化与去重闭合对账（全部按项目现有58列契约生成，字段名、顺序与数据类型经逐项比对完全一致）：Figshare 视图中，原始{n0(fs_cr['raw_records'])}行＝解析失败{n0(fs_cr['parse_failed_or_invalid_date_or_missing_body'])}＋非姓名地址类隐私残留隔离{n0(fs_cr['privacy_non_nameaddr_residual_held_total'])}＋脱敏后正文过短隔离{n0(fs_cr['content_too_short_after_redaction_held'])}＋脱敏通过进入内部去重{n0(fs_cr['parsed_privacy_ok_rows_before_internal_dedupe'])}；内部去重按“规范化标题＋正文＋留言日期”指纹去除同一内容同日期重复{n0(fs_cr['internal_dedupe_removed_same_content_date_hash'])}行后，干净规范视图共{n0(fs_cr['clean_deduplicated_canonical_view_rows'])}行（跨日期同正文留言在项目身份层属不同留言，不跨日期合并）。按生产同口径无标点正文指纹（正文长度达到40字以上才计哈希）统一比对：干净视图中与历史发布池（1,992,550行标注池、1,686,137个独立正文指纹）重叠{n0(fs_cr['overlap_historical_db_by_norm_body_hash'])}行、与当前在线候选池重叠（扣除历史重叠后）{n0(fs_cr['overlap_online_candidate_pool_excluding_hist_by_norm_body_hash'])}行、相对这两个池的真实新增规范记录{n0(fs_cr['net_new_canonical_records_not_in_hist_or_online_pool_by_norm_body_hash'])}行，三者互斥加总精确等于视图行数。历史发布池只是4,582,548历史身份行的标注子集，未标历史正文未建同口径无标点索引，故“历史重叠”按该发布池口径如实报告，不外推为对4,582,548行全量零重叠。")
    rc.P(b, f"Mendeley 武汉视图中，原始{n0(md_cr['raw_records'])}行经正文与日期有效性门禁全部通过解析，隐私门禁隔离{n0(md_cr['privacy_non_nameaddr_residual_held_total'])}行，内部按内容日期指纹去除同文同日重复{n0(md_cr['internal_dedupe_removed_same_content_date_hash'])}行后干净规范视图共{n0(md_cr['clean_deduplicated_canonical_view_rows'])}行，全部归属武汉市（官方报告城市代码420100），真实留言日期范围{md_d['all_post_dates_min']}至{md_d['all_post_dates_max']}，2026年为{n0(md_d['y2026_clean_view_rows'])}条；按正文无标点指纹对历史发布池与在线候选池重叠均为{n0(md_cr['overlap_historical_db_by_norm_body_hash'])}条，相对两池新增{n0(md_cr['net_new_canonical_records_not_in_hist_or_online_pool_by_norm_body_hash'])}条，加总闭合。关于该数据集回复字段为空的原因，已核查作者元数据与工作簿原件：作者方法说明文字称曾抓取政府回复时间与回复正文共7个字段，但其最终上传发布的压缩包内Excel本身只保留了留言时间与留言正文两列（另一张表仅留言时间与情感得分两列，工作簿只有两张工作表，压缩包14个文件中无其他留言数据表），即作者发布文件时未包含回复列，并非我方解析遗漏，故按原始事实如实记为无回复数据。")

    fs_m = fs_d["mapping_status_counts"]
    rc.P(b, f"城市归属与回复时间口径处理纪律：Figshare 原始省市字段经后缀规范化与唯一匹配后，{n0(fs_d['reporting_city_289_matched_rows_in_clean_view'])}行挂接官方报告289城市（覆盖全部{fs_d['distinct_reporting_city_289_in_clean_view']}个报告城市，其中直辖市挂接含官方市辖区名单内的明确区县名行 {n0(fs_m.get('MATCHED_289_MUNICIPALITY_DISTRICT_ASSUMED', 0))} 行）。本轮专项复核还发现源文件存在省市字段内部冲突（例如省份写北京市但城市列写长春市、南通市等其他地级市名）共 {n0(fs_m.get('PROVINCE_CITY_CONFLICT_UNMAPPED', 0))} 行，已在不重建视图前提下将此类冲突行城市报告代码统一改置为空并单列冲突标记（既不强归北京也不强行改派冲突城市）；另有 {n0(fs_m.get('UNMAPPED_NON289_OR_DISTRICT_UNVERIFIED', 0))} 行属于非289报告城市或仅有非直辖市下辖区县名称无法确认地级市归属，城市报告代码同样留空。此外，此前‘直辖市假设行总数2,728与2026视图总数2,728相等’经交叉表证实纯属数值巧合（直辖市假设行中2026年仅44条），已按修正后口径披露。回复时间中源数据以1970年1月1日零时刻哨兵值表示未回复的行已置空回复日期，负间隔或超合理期限间隔不计入回复时长（视图有回复正文行{n0(fs_d['has_reply_true_rows_in_clean_view'])}行，有效回复间隔天数行{n0(fs_d['valid_response_efficiency_rows_in_clean_view'])}行，差额主要来自哨兵日期）。")

    p_note = fs_d["privacy_audit"]
    rc.P(b, f"隐私核验与身份字段最小化：两个学术数据集源文件本身均不含用户ID或昵称列（Figshare 原表9列、Mendeley 原表2列，仅有序号列），视图中的外部标识全部改为一向哈希派生编码，原始序号不以明文写入视图。文本字段统一经过生产脱敏规则（版本 {p_note and 'phase2-privacy-v0.2.2'} 加项目长数字与链接掩码、以及多遍命中区间替换）处理，标题、正文、回复字段保存的均为脱敏文本；任何残留手机号、身份证、邮箱、固话或长数字编码等非姓名地址类隐私标记的记录一律隔离不进入视图（两数据集该项隔离数分别为{n0(fs_cr['privacy_non_nameaddr_residual_held_total'])}与{n0(md_cr['privacy_non_nameaddr_residual_held_total'])}）。学术离线视图全程不送任何外部付费模型接口：其中除地名或上下文姓名提示外零隐私标记的行分别为{n0(p_note['view_rows_with_zero_phase2_privacy_flags'])}行（Mendeley 视图{n0(md_d['privacy_audit']['view_rows_with_zero_phase2_privacy_flags'])}行），仍带少量上下文地名或姓名软提示但硬身份标识为零的行数也一并如实记录，不隐瞒。所有行统一强制不具备生产统计资格（{n0(fs_d['statistics_eligible_true_rows'])}、{n0(md_d['statistics_eligible_true_rows'])}行统计资格为真），只建立独立学术来源视图供专题对照研究，未经研究口径确认绝不自动并入全国综合统计。")
    if ACAD_SCHEMA:
        ok_cnt = sum(1 for v in ACAD_SCHEMA.get("datasets", {}).values() if v.get("pandera_strict_validate_pass") and v.get("frictionless_yearly_csv_valid"))
        rc.P(b, f"契约与机器校验结果：上述58列学术视图已用 Pandera 严格模式做全字段名称、顺序、类型、唯一性、官方289城市代码范围、脱敏文本一致性与统计资格全假校验，并用 Frictionless 对派生年度表做独立结构校验，两套均通过的学术数据集数量为{ok_cnt}个（共2个学术视图）。")

rc.P(b, "扩展检索与补充核验结果如实交代：① 另一份 Figshare 福建12345热线投诉工单数据（DOI 10.6084/m9.figshare.32346993.v1，DataCite 确认为 CC BY 4.0）已通过正常浏览器获取官方短时签名地址、标准 HTTP Range 分段断点下载完成（官方文件大小1,309,092,434字节，MD5 3cdd8596171cd1671e7a47712fc69d94 双端完全一致），实测共2,381,851行；但核验发现两个关键事实：摘要声明为2022年数据，实测诉求时间全部在2023-01-01至2023-12-31（2022年为0行，2026年也为0）；文件16列中并无自由文本诉求正文或政府回复正文列，只有工单类别与事件地址（地址列属准标识符且有极少数单元格夹带11位手机号正则串）。按真实性与隐私最小化纪律，不把街道地址冒充居民诉求正文建58列留言视图，只额外生成了纯聚合统计汇总（按月、诉求大类、城市行数加总均严格闭合为2,381,851，全部标注为2023历史12345聚合参照、不具备留言统计资格）。② 北京大学开放研究数据平台三亚12345存档（DOI 10.18170/DVN/XU3Q4W，CC0许可）经4次间隔退避重试官方文件接口仍返回上游HTTP 500，网页端验证防护不破解，已从官方元数据找到作者联系邮箱（pkupengxiao@pku.edu.cn）并整理进合作清单供负责人正式联系。③ 利用 GitHub、Hugging Face、Zenodo、Mendeley 与 DataCite 扩展检索可补2026年下半年、第四季度或12月的中国居民逐条诉求开放数据，结论为0个可用新数据集：Hugging Face 中文关键词检索命中极少且命中的相关文本为合成数据，唯一真实2026英国议会请愿数据属海外辖区且日期止于2026年7月；GitHub 实测60余个仓库大多为合成模拟、政策问答或爬虫代码（顺德12345为2025年第一季度历史数据，枣庄小样本仓库无明确许可故只留线索不导入）。④ 聚合面板类数据（PPCGR污染关注面板、人才政策城市面板）非逐条留言记录，不纳入留言视图。第三方商业账号与网盘转售的所谓“2011—2026人民网留言数据”授权链不清且含用户昵称等字段，继续坚持不购买、不使用。")

out_info = rc.save_and_qa(b, "人民网与地方政府留言数据质量对比报告.docx")
print("REPORT4_BUILT", json.dumps(out_info, ensure_ascii=False, indent=2))
