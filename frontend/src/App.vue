<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from 'vue'
import { releaseEvents } from './api/http'
import { ensureMeta, meta } from './state/meta'

const appVersion = typeof __APP_VERSION__ !== 'undefined' ? __APP_VERSION__ : 'dev'
const releaseWarn = ref('')
let off: (() => void) | null = null

onMounted(() => {
  ensureMeta()
  off = releaseEvents.onRelease((id) => {
    releaseWarn.value = id
  })
})
onBeforeUnmount(() => off?.())
</script>

<template>
  <div class="app-shell">
    <header class="app-header">
      <div class="header-inner">
        <router-link to="/" class="brand" aria-label="返回全国地图">
          <img src="/brand/logo.png" alt="中国社会科学院数量经济与技术经济研究所" class="brand-logo" />
          <span class="brand-text">
            <strong>居民政策诉求监测分析平台</strong>
            <small>全国居民诉求研究 · 研究候选系统</small>
          </span>
        </router-link>
        <nav class="main-nav" aria-label="主导航">
          <router-link to="/" exact-active-class="active">全国概览</router-link>
          <router-link to="/cities" active-class="active">城市分析</router-link>
          <router-link to="/search" active-class="active">诉求检索</router-link>
          <router-link to="/notes" active-class="active">数据说明</router-link>
        </nav>
        <div class="header-meta">
          <span class="chip">版本 {{ appVersion }}</span>
          <span v-if="meta.versions" class="chip info">研究候选数据</span>
        </div>
      </div>
    </header>

    <p v-if="releaseWarn" class="release-warn no-print" :title="`技术标识：${releaseWarn}`">
      检测到数据版本已切换，为保证统计口径一致，请
      <a href="javascript:location.reload()">刷新页面</a>。
    </p>

    <main class="page">
      <router-view />
    </main>

    <footer class="app-footer">
      <div class="footer-inner">
        <p>
          研究候选系统：主题与性质标签为模型候选（同源 AI 盲标，非人工真值，人工质量验证尚未完成）；
          回应效率口径为“已记录回复时间差”（单一回复时间字段，非行政办结耗时）；未知地域单列；案例声音以议题级聚合描述呈现，真实脱敏原声待逐条展示授权。
        </p>
        <p class="tiny">
          数据更新时间：{{ meta.versions?.data_updated_at || '未记录（不以系统时间替代）' }} · 数据版本 {{ meta.versions?.release_id || '—' }} · 数据版本与统计口径见
          <router-link to="/notes">数据说明与限制</router-link>
        </p>
      </div>
    </footer>
  </div>
</template>

<style scoped>
.app-header {
  position: sticky; top: 0; z-index: 50;
  background: var(--c-surface);
  border-bottom: 1px solid var(--c-line);
}
.header-inner {
  max-width: var(--content-max); margin: 0 auto;
  height: var(--header-h);
  display: flex; align-items: center; gap: 24px;
  padding: 0 24px;
}
.brand { display: flex; align-items: center; gap: 10px; flex: 0 0 auto; text-decoration: none; }
.brand:hover { text-decoration: none; }
.brand-logo { height: 38px; width: auto; flex: 0 0 auto; }
.brand-text strong { display: block; font-size: 15px; color: var(--c-ink); letter-spacing: .01em; white-space: nowrap; }
.brand-text small { display: block; font-size: 10px; color: var(--c-faint); letter-spacing: .04em; white-space: nowrap; }
.main-nav { display: flex; gap: 4px; flex: 1 1 auto; min-width: 0; overflow-x: auto; scrollbar-width: none; }
.main-nav::-webkit-scrollbar { display: none; }
.main-nav a {
  color: #515f6b; text-decoration: none;
  font-size: var(--text-sm);
  padding: 7px 14px; border-radius: var(--r-md);
  white-space: nowrap;
}
.main-nav a:hover { background: var(--c-surface-soft); color: var(--c-primary); text-decoration: none; }
.main-nav a.active { background: var(--c-info-bg); color: var(--c-primary); font-weight: 600; }
.header-meta { display: flex; gap: 8px; align-items: center; }
.release-warn {
  margin: 0; padding: 8px 24px; font-size: var(--text-sm);
  background: var(--c-warn-bg); color: var(--c-warn);
  border-bottom: 1px solid #eadcbb;
}
.app-footer { background: var(--c-surface); border-top: 1px solid var(--c-line); margin-top: 28px; }
.footer-inner { max-width: var(--content-max); margin: 0 auto; padding: 12px 24px 16px; }
.footer-inner p { font-size: var(--text-xs); color: var(--c-muted); line-height: 1.7; }
.footer-inner .tiny { color: var(--c-faint); font-size: var(--text-2xs); margin-top: 2px; }
@media (max-width: 1280px) {
  .header-inner { gap: 12px; }
  .brand-text small { display: none; }
  .main-nav a { padding: 7px 10px; font-size: 13px; }
}
@media (max-width: 900px) {
  .brand-text { display: none; }
  .header-meta { display: none; }
}
@media (max-width: 640px) {
  .header-inner {
    height: auto; min-height: var(--header-h);
    padding: 6px 12px; gap: 6px 10px; flex-wrap: wrap;
  }
  .brand-logo { height: 30px; }
  .main-nav { flex: 1 1 100%; flex-wrap: wrap; overflow-x: visible; gap: 2px; }
  .main-nav a { padding: 5px 9px; font-size: var(--text-xs); }
  .release-warn { padding: 8px 12px; }
  .footer-inner { padding: 12px 14px 16px; }
}
</style>
