// Phase 9.0 People.cn official page-navigation browser worker.
// Protocol: newline-delimited JSON on stdin -> one JSON response line on stdout.
// Compliance model:
// - Lists: real list page loaded once; official Vue component's own getData() method
//   executes with official signature/interceptors and natural list-page context.
// - Details: real browser page.goto() navigation to public detail URL; official page
//   runs its own code and Jiasule JS handshake natively in Chromium.
// - DOM parsing reads ONLY publicly rendered fields. No API replay, no signature
//   forgery, no captcha solving. On 403/429/captcha/block text: report block so the
//   engine immediately opens circuit breaker and stops source requests.
const readline = require('readline');

let chromium = null;
let browser = null;
let context = null;
let listPage = null;
let detailPage = null;

const state = {
  initialized: false,
  captchaLatched: false,
  dataCalls: 0,
  startedAt: Date.now(),
};

// Only non-essential third-party scripts/media/fonts; never block official JS or WAF/captcha JS.
const BLOCK_ROUTE = /tinymce|\/transfer\/map|3gimg\.qq\.com|\/iat\/index|res2\.wx\.qq\.com|appx\/web-view|hm\.baidu\.com|track_add|\.(png|jpg|jpeg|gif|mp4|woff2?)(\?|$)/i;

function loadChromium() {
  const candidates = [
    process.env.RADS_PLAYWRIGHT_MODULE,
    'playwright-core',
    '/ssd/rads_phase90/runtime/node_modules/playwright-core',
    process.cwd() + '/node_modules/playwright-core',
    process.cwd() + '/frontend/node_modules/playwright-core',
  ].filter(Boolean);
  for (const c of candidates) {
    try { return require(c).chromium; } catch (e) {}
  }
  throw new Error('playwright-core not found (set RADS_PLAYWRIGHT_MODULE)');
}

async function captchaVisible(pg) {
  if (!pg) return 1;
  try {
    return await pg.evaluate(() => {
      const vis = (el) => {
        if (!el) return false;
        const r = el.getBoundingClientRect();
        const st = window.getComputedStyle(el);
        return r.width > 2 && r.height > 2 && st.display !== 'none' && st.visibility !== 'hidden';
      };
      for (const s of ['iframe[src*="captcha"]', '.aliyun-captcha', '[id*="aliyunCaptcha"]']) {
        for (const el of Array.from(document.querySelectorAll(s))) {
          if (vis(el)) return 1;
        }
      }
      const bodyTxt = document.body ? document.body.innerText.slice(0, 3000) : '';
      if (/安全验证|滑块验证|请完成验证/.test(bodyTxt) && !bodyTxt.includes('留言ID:')) return 1;
      return 0;
    });
  } catch (e) { return 1; }
}

async function pageBlockState(pg) {
  if (!pg) return 'NO_PAGE';
  try {
    return await pg.evaluate(() => {
      const t = document.body ? document.body.innerText : '';
      if (t.includes('您的IP最近有可疑') || t.includes('可疑的攻击行为') || t.includes('访问过于频繁') || t.includes('cli_ip')) return 'IP_BLOCKED';
      return null;
    });
  } catch (e) { return null; }
}

async function guardBeforeRequest() {
  if (state.captchaLatched) return { ok: false, error_kind: 'CAPTCHA_LATCHED_STOP' };
  if ((await captchaVisible(listPage)) || (await captchaVisible(detailPage))) {
    state.captchaLatched = true;
    return { ok: false, error_kind: 'CAPTCHA_PRESENT' };
  }
  const bs = (await pageBlockState(listPage)) || (await pageBlockState(detailPage));
  if (bs) return { ok: false, error_kind: 'HTTP_BLOCKED', block_text: bs, http_status: 403 };
  return null;
}

function projectListItem(x) {
  return {
    tid: x.tid != null ? String(x.tid) : null,
    leaf_fid: x.fid != null ? Number(x.fid) : null,
    forum_name: x.forumName || null,
    forum_path_name: x.forumPathName || null,
    p_forum_names: Array.isArray(x.pForumNames) ? x.pForumNames.filter(v => typeof v === 'string') : [],
    type_id: x.typeId == null ? null : Number(x.typeId),
    type_name: x.typeName || null,
    domain_id: x.domainId == null ? null : Number(x.domainId),
    domain_name: x.domainName || null,
    state_info: x.stateInfo || null,
    process_state: x.processState == null ? null : Number(x.processState),
    trace_state: x.traceState == null ? null : Number(x.traceState),
    create_dateline: x.createDateline || null,
    last_answer_time: x.lastAnswerTime || null,
  };
}

async function doListPage(cmd) {
  await listPage.bringToFront();
  const fid = String(cmd.fid);
  const position = cmd.position ? Number(cmd.position) : 0;
  const lastItem = cmd.lastItem ? String(cmd.lastItem) : '';
  const orderType = cmd.orderType || 2;
  let captureResolve = null;
  let settled = false;
  const captured = new Promise(res => { captureResolve = res; });
  const listener = (resp) => {
    const u = resp.url();
    if (!u.includes('/v1/threads/list/') || settled) return;
    settled = true;
    (async () => {
      const headers = resp.headers() || {};
      const ct = (headers['content-type'] || '').toLowerCase();
      const info = { status: resp.status(), contentType: ct, retryAfter: headers['retry-after'] || null, json: null, isHtml: ct.includes('html') };
      if (info.status === 200 && !info.isHtml) {
        try { info.json = JSON.parse(await resp.text()); } catch (e) { info.parseErr = true; }
      }
      captureResolve(info);
    })();
  };
  context.on('response', listener);
  try {
    const okTrigger = await listPage.evaluate(({ fid, position, lastItem, orderType }) => {
      let vm = window.__radsListVm;
      if (!vm || !vm.$options || !vm.$options.methods || !vm.$options.methods.getData) {
        vm = null;
        for (const el of Array.from(document.querySelectorAll('div.adviceMain'))) {
          if (el.__vue__ && el.__vue__.$options.methods && el.__vue__.$options.methods.getData) { vm = el.__vue__; break; }
        }
        if (!vm) {
          for (const el of Array.from(document.querySelectorAll('*'))) {
            const v = el.__vue__;
            if (v && v.$options && v.$options.methods && v.$options.methods.getData && 'lastItem' in (v.$data || {})) { vm = v; break; }
          }
        }
        window.__radsListVm = vm;
      }
      if (!vm) return false;
      vm.fid = String(fid);
      vm.position = position;
      if (vm.dataForm) vm.dataForm.messageType = '';
      vm.replyStatus = 1;
      vm.timeSorting = orderType;
      vm.lastItem = lastItem;
      vm.replyList = [];
      vm.loadData = false;
      // Official component method call (bound by Vue).
      vm.getData();
      return true;
    }, { fid, position, lastItem, orderType });
    if (!okTrigger) return { ok: false, error_kind: 'NO_LIST_COMPONENT_VM' };

    const info = await Promise.race([
      captured,
      new Promise(res => setTimeout(() => res(null), 22000)),
    ]);
    state.dataCalls++;
    if (!info) {
      process.stderr.write('LIST_TIMEOUT fid=' + fid + ' listUrl=' + listPage.url() + String.fromCharCode(10));
      const g = await guardBeforeRequest();
      if (g) return g;
      // Fallback: official component finished loading (loadData false) and populated replyList
      const fallback = await listPage.evaluate(() => {
        const vm = window.__radsListVm;
        if (!vm || vm.loadData !== false) return null;
        const arr = Array.isArray(vm.replyList) ? vm.replyList : [];
        return { items: arr.map(x => ({tid: x.tid != null ? String(x.tid) : null, leaf_fid: x.fid != null ? Number(x.fid) : null, forum_name: x.forumName || null, forum_path_name: x.forumPathName || null, p_forum_names: Array.isArray(x.pForumNames) ? x.pForumNames.filter(v => typeof v === 'string') : [], type_id: x.typeId == null ? null : Number(x.typeId), type_name: x.typeName || null, domain_id: x.domainId == null ? null : Number(x.domainId), domain_name: x.domainName || null, state_info: x.stateInfo || null, create_dateline: x.createDateline || null, last_answer_time: x.lastAnswerTime || null})).filter(x => x.tid), cursor_next: vm.lastItem != null ? String(vm.lastItem) : null };
      });
      if (fallback && fallback.items.length > 0) {
        return { ok: true, items: fallback.items, raw_count: fallback.items.length, cursor_next: fallback.cursor_next, fallbackUsed: true };
      }
      return { ok: false, error_kind: 'LIST_RESPONSE_TIMEOUT' };
    }
    if (info.status === 403 || info.status === 429 || info.isHtml) {
      return { ok: false, error_kind: 'HTTP_BLOCKED', http_status: info.status, retry_after: info.retryAfter, html_response: info.isHtml };
    }
    const j = info.json;
    if (!j || !j.result || j.result.code !== '0' || !j.resultData) {
      return { ok: false, error_kind: 'BIZ_CODE', code: j && j.result && j.result.code != null ? String(j.result.code) : null, msg: String((j && j.msg) || '').slice(0, 80) };
    }
    const rd = j.resultData;
    const arr = Array.isArray(rd.data) ? rd.data : [];
    const items = arr.map(projectListItem).filter(x => x.tid);
    return {
      ok: true,
      items,
      raw_count: arr.length,
      cursor_next: rd.lastItem != null ? String(rd.lastItem) : null,
      timeSpan: rd.timeSpan == null ? null : Number(rd.timeSpan),
    };
  } finally {
    context.off('response', listener);
  }
}

async function doDetail(cmd) {
  await detailPage.bringToFront();
  const tid = String(cmd.tid);
  const apiResponses = [];
  const listener = (resp) => {
    if (resp.url().includes('/v1/threads/content')) {
      const ct = (resp.headers()['content-type'] || '').toLowerCase();
      apiResponses.push({ status: resp.status(), isHtml: ct.includes('html') });
    }
  };
  detailPage.on('response', listener);
  try {
    const mainResp = await detailPage.goto('https://liuyan.people.com.cn/threads/content?tid=' + encodeURIComponent(tid), {
      waitUntil: 'commit', timeout: 25000,
    });
    const mainStatus = mainResp ? mainResp.status() : 0;
    state.dataCalls++;
    if (mainStatus === 403 || mainStatus === 429) {
      return { ok: false, error_kind: 'HTTP_BLOCKED', http_status: mainStatus };
    }
    let waitErr = null;
    try {
      await detailPage.waitForFunction((t) => {
        const b = document.body ? document.body.innerText : '';
        return b.includes('留言ID:' + t) || b.includes('您的IP最近有可疑') || b.includes('可疑的攻击行为');
      }, tid, { timeout: 20000 });
    } catch (e) { waitErr = String(e && e.message || e).slice(0, 100); }

    if (apiResponses.some(x => x.status === 403 || x.status === 429)) {
      return { ok: false, error_kind: 'HTTP_BLOCKED', http_status: 403, stage: 'detail_api_403' };
    }
    const cap = await captchaVisible(detailPage);
    if (cap) {
      state.captchaLatched = true;
      return { ok: false, error_kind: 'CAPTCHA_PRESENT' };
    }
    const bstate = await pageBlockState(detailPage);
    if (bstate) return { ok: false, error_kind: 'HTTP_BLOCKED', block_text: bstate };

    const dom = await detailPage.evaluate((expectedTid) => {
      const txt = (el) => el ? (el.innerText || '').replace(/ /g, ' ').trim() : null;
      const allMsgBlocks = Array.from(document.querySelectorAll('[id^="mainContainerDetail"]')).filter(e => e.querySelector('li.replyMsg'));
      const b0 = allMsgBlocks[0] || Array.from(document.querySelectorAll('.replyInfo')).find(b => b.querySelector('li.replyMsg'));
      if (!b0) return { missingMain: true, bodyHead: (document.body ? document.body.innerText : '').slice(0, 160) };
      const li = b0.querySelector('li.replyMsg');
      const spans = Array.from(li.querySelectorAll('span')).map(s => txt(s)).filter(Boolean);
      const idSpan = spans.find(s => /^留言ID[:：]\s*\d+$/.test(s));
      const idMatch = idSpan ? idSpan.match(/^留言ID[:：]\s*(\d+)$/) : null;
      const domTid = idMatch ? idMatch[1] : null;
      const msgTimeSpan = spans.find(s => /^\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}(:\d{2})?$/.test(s));

      // Official replies: p.handleContent is exclusive to official reply bodies.
      const bodies = Array.from(document.querySelectorAll('p.handleContent'));
      function precedes(a, b) {
        return !!(a.compareDocumentPosition(b) & Node.DOCUMENT_POSITION_PRECEDING);
      }
      const replies = bodies.map(el => {
        // find ancestor containing h4 and .handleTime (bounded)
        let box = el.parentElement;
        for (let i = 0; i < 6 && box; i++) {
          if (box.querySelector('h4') && box.querySelector('.handleTime')) break;
          box = box.parentElement;
        }
        let org = null, rtime = null, redit = null;
        if (box) {
          const h4s = Array.from(box.querySelectorAll('h4')).filter(h => precedes(h, el) || h === el);
          org = h4s.length ? txt(h4s[h4s.length - 1]) : txt(box.querySelector('h4'));
          const hts = Array.from(box.querySelectorAll('.handleTime')).map(h => txt(h)).filter(Boolean);
          const beforeTimes = hts.filter(t => !t.includes('最后编辑') && !t.includes('用户评价'));
          // Filter to .handleTime elements preceding body
          const beforeEls = Array.from(box.querySelectorAll('.handleTime')).filter(h => precedes(h, el) && !txt(h).includes('最后编辑'));
          rtime = beforeEls.length ? txt(beforeEls[beforeEls.length - 1]) : (beforeTimes.length ? beforeTimes[0] : null);
          const editEls = Array.from(box.querySelectorAll('.handleTime')).map(h => txt(h)).filter(t => t && t.includes('最后编辑'));
          redit = editEls.length ? editEls[editEls.length - 1].replace('最后编辑于', '').trim() : null;
        }
        return { reply_organization: org, reply_time_text: rtime, reply_edited_time_text: redit, reply_content: txt(el) || '' };
      }).filter(r => r.reply_content);

      return {
        domTid,
        expectedTid,
        subject: txt(b0.querySelector('h1.fl')),
        content: txt(b0.querySelector('p.replyContentMain')),
        type_name: txt(b0.querySelector('p.typeNameD')),
        domain_name: txt(b0.querySelector('p.domainName')),
        state_info: txt(b0.querySelector('p.stateInfo')),
        msg_time_text: msgTimeSpan || null,
        crumb: txt(b0.querySelector('.replyObject')),
        replies,
      };
    }, tid);

    if (dom.domTid !== String(tid)) {
      if (apiResponses.some(x => x.status === 403 || x.status === 429 || x.isHtml)) {
        return { ok: false, error_kind: 'HTTP_BLOCKED', http_status: 403, stage: 'detail_api_html_or_403' };
      }
      // API responded with business code or page genuinely has no public message
      if (waitErr) {
        return { ok: false, error_kind: 'DETAIL_UNAVAILABLE_OR_TIMEOUT', dom_head: (dom.bodyHead || '').slice(0, 80) };
      }
      return { ok: false, error_kind: 'TID_MISMATCH' };
    }

    // Parse minute-precision public DOM times -> structured fields (no fabricated seconds).
    function parseDomDt(s) {
      if (!s) return { date: null, dt: null };
      const m = String(s).match(/(\d{4}-\d{2}-\d{2})\s+(\d{2}:\d{2}(?::\d{2})?)/);
      return m ? { date: m[1], dt: m[1] + ' ' + m[2] } : { date: null, dt: null };
    }
    const mt = parseDomDt(dom.msg_time_text);
    const replies = dom.replies.map(r => {
      const rt = parseDomDt(r.reply_time_text);
      const et = parseDomDt(r.reply_edited_time_text);
      return {
        reply_dateline: null, reply_lastupdate: null,
        reply_time: rt.dt, reply_date: rt.date,
        reply_edited_time: et.dt,
        reply_organization: r.reply_organization,
        reply_content: r.reply_content,
      };
    });
    const latest = replies.length ? replies[replies.length - 1] : null;
    return {
      ok: true,
      unavailable: false,
      tid: String(dom.domTid),
      input_format: 'public_dom',
      board_fid: cmd.leaf_fid != null ? cmd.leaf_fid : null,
      forum_name: null,
      forum_path_name: dom.crumb,
      crumb_text: dom.crumb,
      p_forum_names: [],
      subject: dom.subject || '',
      content: dom.content || '',
      post_date: mt.date,
      post_time: mt.dt,
      type_id: cmd.type_id != null ? cmd.type_id : null,
      type_name: dom.type_name || null,
      domain_id: cmd.domain_id != null ? cmd.domain_id : null,
      domain_name: dom.domain_name || null,
      state_info: dom.state_info || null,
      c_url: null,
      reply_date: latest ? latest.reply_date : null,
      reply_time: latest ? latest.reply_time : null,
      reply_edited_time: latest ? latest.reply_edited_time : null,
      dept: latest ? latest.reply_organization : null,
      reply: latest ? latest.reply_content : null,
      replies,
      non_official_items_count: 0,
    };
  } finally {
    detailPage.off('response', listener);
  }
}

async function handle(cmd) {
  if (cmd.cmd === 'init') {
    chromium = loadChromium();
    const executablePath = cmd.executablePath || process.env.RADS_CHROME_PATH || undefined;
    browser = await chromium.launch({
      executablePath,
      headless: true,
      args: ['--no-sandbox', '--disable-dev-shm-usage'],
    });
    context = await browser.newContext({ viewport: { width: 1366, height: 900 }, locale: 'zh-CN' });
    await context.route(BLOCK_ROUTE, r => r.abort());
    // Wire-level pacing guard: a single page.goto can make the SPA fire multiple data POSTs back-to-back.
    // Python-side limiter only spaces goto calls; enforce >=10.5s between real wire continuations of /v1/threads/ POSTs
    // by delaying route.continue() (never modifying payload/headers/signature, never forging responses).
    context.__radsLastDataPostAt = 0;
    await context.route(/\/v1\/threads\//, async (route) => {
      const req = route.request();
      if (req.method() === 'POST') {
        const now = Date.now();
        const minGapMs = 10500;
        const waitMs = Math.max(0, minGapMs - (now - context.__radsLastDataPostAt));
        if (waitMs > 0) {
          await new Promise(resolve => setTimeout(resolve, waitMs));
        }
        context.__radsLastDataPostAt = Date.now();
      }
      await route.continue();
    });
    listPage = await context.newPage();
    detailPage = await context.newPage();
    const warmUrl = cmd.warmUrl || 'https://liuyan.people.com.cn/threads/list?fid=3966';
    await listPage.goto(warmUrl, { waitUntil: 'commit', timeout: 30000 });
    await listPage.waitForFunction(() => document.body && document.querySelectorAll('div.adviceMain').length > 0, { timeout: 30000 });
    await listPage.waitForTimeout(1500);
    const okVm = await listPage.evaluate(() => {
      for (const el of Array.from(document.querySelectorAll('div.adviceMain'))) {
        if (el.__vue__ && el.__vue__.$options && el.__vue__.$options.methods && el.__vue__.$options.methods.getData) {
          window.__radsListVm = el.__vue__;
          return true;
        }
      }
      for (const el of Array.from(document.querySelectorAll('*'))) {
        const v = el.__vue__;
        if (v && v.$options && v.$options.methods && v.$options.methods.getData && 'lastItem' in (v.$data || {})) {
          window.__radsListVm = v;
          return true;
        }
      }
      return false;
    });
    if (!okVm) return { ok: false, error_kind: 'INIT_NO_LIST_VM' };
    const g = await guardBeforeRequest();
    if (g) return g;
    state.initialized = true;
    state.captchaLatched = false;
    return { ok: true };
  }

  if (cmd.cmd === 'ping') {
    return { ok: true, data: { initialized: state.initialized, data_calls: state.dataCalls, rss_mb: Math.round(process.memoryUsage().rss / 1048576), captcha_latched: state.captchaLatched } };
  }
  if (cmd.cmd === 'close') {
    try { await browser.close(); } catch (e) {}
    return { ok: true };
  }
  if (!state.initialized) return { ok: false, error_kind: 'NOT_INITIALIZED' };

  const guard = await guardBeforeRequest();
  if (guard) return guard;

  if (cmd.cmd === 'list_page') return doListPage(cmd);
  if (cmd.cmd === 'detail') return doDetail(cmd);
  return { ok: false, error_kind: 'UNKNOWN_CMD' };
}

async function main() {
  const rl = readline.createInterface({ input: process.stdin, terminal: false });
  let chain = Promise.resolve();
  rl.on('line', (line) => {
    const s = line.trim();
    if (!s) return;
    chain = chain.then(async () => {
      let msg;
      try { msg = JSON.parse(s); } catch (e) {
        process.stdout.write(JSON.stringify({ id: null, ok: false, error_kind: 'BAD_JSON' }) + '\n');
        return;
      }
      let resp;
      try { resp = await handle(msg); } catch (e) { resp = { ok: false, error_kind: 'WORKER_EXCEPTION', msg: String(e && e.message || e).slice(0, 200) }; }
      resp.id = msg.id;
      process.stdout.write(JSON.stringify(resp) + '\n');
      if (msg.cmd === 'close') { rl.close(); process.exit(0); }
    });
  });
  process.on('SIGTERM', async () => { try { if (browser) await browser.close(); } catch (e) {} process.exit(0); });
  process.on('SIGINT', async () => { try { if (browser) await browser.close(); } catch (e) {} process.exit(0); });
}
main();
