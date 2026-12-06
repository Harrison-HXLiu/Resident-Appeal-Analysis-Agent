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
          <svg class="brand-mark" viewBox="0 0 32 32" aria-hidden="true">
            <rect x="1" y="1" width="30" height="30" rx="7" fill="var(--c-primary)" />
            <path d="M8 21.5V10.5h7.2c2.6 0 4.3 1.5 4.3 3.9 0 1.8-.9 3-2.6 3.6l3.1 3.5h-3.2l-2.7-3.2h-3v3.2H8zm3.1-5.7h3.8c1.3 0 2-.7 2-1.6 0-1-.7-1.6-2-1.6h-3.8v3.2z" fill="#fff" />
            <rect x="21" y="22" width="4" height="2" fill="#fff" opacity=".75" />
          </svg>
          <span class="brand-text">
            <strong>全国居民诉求研究平台</strong>
            <small>居民政策诉求分析 · 研究候选系统</small>
          </span>
        </router-link>
        <nav class="main-nav" aria-label="主导航">
          <router-link to="/" exact-active-class="active">全国概览</router-link>
          <router-link to="/cities" active-class="active">城市分析</router-link>
          <router-link to="/search" active-class="active">诉求检索</router-link>
          <router-link to="/notes" active-class="active">数据说明</router-link>
        </nav>
        <div class="header-meta">
          <span class="chip">v{{ appVersion }} · 候选</span>
          <span v-if="meta.versions" class="chip info">数据版本 {{ meta.versions.release_id ?? '—' }}</span>
        </div>
      </div>
    </header>

    <p v-if="releaseWarn" class="release-warn no-print">
      检测到数据版本已切换（{{ releaseWarn }}），为保证口径一致，请
      <a href="javascript:location.reload()">刷新页面</a>。
    </p>

    <main class="page">
      <router-view />
    </main>

    <footer class="app-footer">
      <div class="footer-inner">
        <p>
          研究候选系统：主题与性质标签为模型候选（同源 AI 盲标，非人工真值，人工验证 PENDING_MANUAL_VALIDATION）；
          回复日期间隔非行政办结耗时；未知地域单列；案例声音以议题级聚合描述呈现，真实脱敏原声待逐条展示授权。
        </p>
        <p class="tiny">
          数据版本 {{ meta.versions?.release_id ?? '—' }} · 统计口径 {{ meta.versions?.statistics_version ?? '—' }} ·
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
.brand-mark { width: 28px; height: 28px; flex: 0 0 auto; }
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
</style>
