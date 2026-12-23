"""Offline research draft from the same aggregate release as the v9 charts."""
import csv
import json
from collections import Counter, defaultdict

FIELDS = dict(size='city_size_group_4', gdp='economic_group', income='income_group',
              industry='industry_structure_group', resource='resource_city_2013',
              population='population_structure_group', region='region_official')
ROLE = """你是城市治理与社会政策研究者，为社会科学研究机构写全国居民政策诉求研究报告。用自然、具体的中文写有论点的连贯文章。自主寻找表面相似背后的需求差别、反例、转折和制度含义。深入到二级事项，讲清居民要解决什么问题、为何不同，需要时用少量关键数字支撑。不要逐项报数、套话、写工作计划或编造留言和原因。方法说明由文末统一提供，正文只在改变判断时谈样本。比率取原表两位小数。按指定英文键返回JSON对象，值为用换行分段的纯正文。"""


def material(root, period):
    import polars as pl
    fp = json.loads((root/'NATIONAL_REPORT_FACTPACK_V1.json').read_text())
    year, window = period.split('-')
    trend = fp['trend_by_window_type'][window]
    years = [y for y in trend['years'] if y <= year]
    cohort = trend['cohort']
    quarters = {y+'-Q'+q: y for y in years for q in ('12' if window == 'H1' else window[1])}
    with (root/'CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv').open(encoding='utf-8-sig') as f:
        city = {r['reporting_city_id']: r for r in csv.DictReader(f)}
    meta = fp['taxonomy']['l2_meta']
    names = {r['l1_id']: r['l1_name'] for r in meta.values()}
    names.update({k: v['l2_name'] for k,v in meta.items()})
    series = defaultdict(Counter)
    cities = defaultdict(Counter)
    types = defaultdict(lambda: defaultdict(Counter))
    def rows(file, *cols):
        return pl.read_parquet(root/'map'/file, columns=['reporting_city_id','quarter_effective',*cols,'messages']).iter_rows()
    for c,q,a,b,n in rows('city_quarter_topic_l2.parquet','v3_topic_l1_id','v3_topic_l2_id'):
        if q not in quarters or not n:
            continue
        y = quarters[q]
        for k in ('total',a,b):
            series[y,False][k] += n
            if c in cohort['cohort_city_ids']:
                series[y,True][k] += n
            if y == year:
                cities[c][k] += n
    for c,q,b,t,n in rows('city_quarter_l2_ctype.parquet','v3_topic_l2_id','v3_predicted_type'):
        if quarters.get(q) == year and b in meta and t:
            for k in (b,meta[b]['l1_id']):
                types[c][k][t] += n
    def pct(r,k):
        return round(100*r[k]/r['total'],2)
    history = {}
    for fixed,source in enumerate((trend,cohort)):
        for y in years:
            if series[y,fixed]['total'] != source['denominator_by_year'][y]:
                raise ValueError((y,fixed,series[y,fixed]['total']))
        history['固定城市' if fixed else '全国'] = {names[k]:[pct(series[y,fixed],k) for y in years] for k in names}
    def group(ids):
        counts = Counter()
        for c in ids:
            counts.update(cities[c])
        table = {}
        for k,n in counts.most_common():
            if k == 'total':
                continue
            lead = max(ids,key=lambda c:cities[c][k])
            mix = Counter()
            for c in ids:
                mix.update(types[c][k])
            table[names[k]] = [n,pct(counts,k),round(sum(100*cities[c][k]/cities[c]['total'] for c in ids)/len(ids),2),
                               city[lead]['city_name'],round(100*cities[lead][k]/n,2),dict(mix),round(100*(n-cities[lead][k])/(counts['total']-cities[lead]['total']),2) if len(ids)>1 else None]
        return dict(城市数=len(ids),留言数=counts['total'],分布=table)
    groups = {}
    for key,field in FIELDS.items():
        ids = defaultdict(list)
        for c in cities:
            label = city[c][field]
            if label:
                ids[{'YES':'资源型','NOT_IN_2013_LIST':'未列入资源型名单'}.get(label,label)].append(c)
        groups[key] = {label:group(seq) for label,seq in ids.items()}
    return dict(报告期=period,全国=group(cities),历年同期占比=history,年份=years,固定城市数=cohort['cohort_city_count'],
                组别=groups,所属领域={v['l2_name']:v['l1_name'] for v in meta.values()})


def requests(d):
    def extract(group, topics):
        return {name:dict(条数=v[0],占比=v[1],等权=v[2],贡献首城=v[3],首城贡献率=v[4],
                          性质=v[5],去首城占比=v[6]) for name,v in group['分布'].items() if name in topics}
    common = dict(报告期=d['报告期'],口径='占比均为组内全部有效分类留言的百分比。等权为各市占比均值。去首城指分子分母同时剔除该事项贡献最多城市。性质为模型预测。')
    topics = '交通出行 政务服务 社会保障与社会救助 住房及服务 市场监管与消费维权 劳动就业与收入 医保参保与待遇 户籍户政 消费合同履约与售后服务 停车供给与收费 欠薪与讨薪 房屋质量 公积金 道路通行与拥堵 综合社保缴纳、补缴与转移 公交地铁'.split()
    yield dict(common,章节='national',任务='只返回overview总体格局、issues具体需求、trend领域变化、change二级事项变化四个键，共约2100字。分析前三领域总量接近而公共部门要做的事有何不同。追踪住房内部变化，辨析社保全国与固定样本方向。',本期=extract(d['全国'],topics),年份=d['年份'],固定城市数=d['固定城市数'],同期={k:{t:v[t] for t in topics} for k,v in d['历年同期占比'].items()})
    focus = dict(size='欠薪与讨薪 房屋质量 消费合同履约与售后服务',gdp='政府信息公开 人才引进 公积金',income='医保参保与待遇 欠薪与讨薪 消费合同履约与售后服务',industry='道路通行与拥堵 噪音扰民 欠薪与讨薪',resource='市政设施与道路附属设施维护 供水与停水 公交地铁',population='养老保险 政府信息公开 欠薪与讨薪',region='供暖 市政设施与道路附属设施维护 道路通行与拥堵')
    yield dict(common,章节='comparison',任务='只返回size,gdp,income,industry,resource,population,region七个键，每节约420字。把各节写成不同的研究问题，区分个别城市集中表达和较广泛的服务需求，深入说明这些事项对具体服务环节意味着什么。注意城市属性不能推到个人。各组列举的仅为选题。',分组={k:{l:[g['城市数'],g['留言数'],extract(g,focus[k].split())] for l,g in groups.items()} for k,groups in d['组别'].items()})


def edition(base, facts, sections):
    """Build the review copy only after editorial verification. No template fallback."""
    import base64
    import io
    import re
    import zipfile
    from national_agent.phase42.report_v9.exporters import render_html, render_markdown

    if base['period'] != facts['报告期']:
        raise ValueError('报告与统计期不一致')
    charts = {b['chart']['id'].split('_')[0]: b for b in base['blocks'] if b['type']=='chart'}
    blocks = []
    def add(kind, text):
        blocks.append(dict(type=kind, text=text))
    def prose(key):
        value = sections[key].strip()
        if not value:
            raise ValueError('缺少正文 '+key)
        for line in value.splitlines():
            if line.strip():
                add('p', line.strip())
    add('h2','摘要')
    prose('abstract')
    add('h2','一、居民政策诉求的构成与变化')
    titles = ['相近的留言量，不同的服务需求','从具体事项看居民需要的帮助','历年同期的变化','全国与固定城市的对照',
              '城市规模','经济发展水平','居民收入水平','产业结构','资源型城市','人口结构','区域差异']
    for i,key in enumerate(['overview','issues','trend','change',*FIELDS],1):
        if i == 5:
            add('h2','二、不同城市的居民诉求差异')
        add('h3',titles[i-1])
        prose(key)
        chart = charts['fig'+str(i)]['chart'].copy()
        if i >= 5:
            groups = facts['组别'][key]
            chart['note'] = '组内占比。有效分类留言数为' + '、'.join(
                f"{label} {g['留言数']}条" for label,g in groups.items())
        else:
            chart['note'] = ['占本期全国有效分类留言的比例。','各领域展示前三项。','历年上半年，按本期前五领域回溯。','历年上半年，按本期前三事项回溯。'][i-1]
        blocks.append(dict(type='chart', chart=chart))
    add('h3','综合判断')
    prose('synthesis')
    add('h2','数据与方法')
    prose('methods')
    text = ''.join(b['text'] for b in blocks if b['type']=='p')
    report = dict(base, blocks=blocks, paid_api_used=True, han_char_count=len(re.findall('[一-鿿]',text)),
                  non_space_char_count=len(''.join(text.split())))
    html = render_html(report).replace('</style>', 'article.report p:not(.chart-note){text-indent:2em;line-height:1.95;margin:1em 0}figure{break-inside:avoid}</style>')
    md = render_markdown(report)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf,'w',zipfile.ZIP_DEFLATED) as z:
        z.writestr('facts.json',json.dumps(facts,ensure_ascii=False))
        z.writestr('report.md',md)
        z.writestr('report.html',html)
    return dict(release=base['release_id'],data=dict(html=html,text=md,year=int(base['period'][:4]),
                available_periods=base['available_periods'],package=base64.b64encode(buf.getvalue()).decode()))
