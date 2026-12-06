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
          <img src="/brand/logo.png" alt="研究机构标识" class="brand-logo" />
          <span class="brand-text">
            <strong>全国居民政策诉求研究平台</strong>
            <small>Resident Appeal Analysis · Research Platform</small>
          </span>
        </router-link>
        <nav class="main-nav" aria-label="主导航">
          <router-link to="/" exact-active-class="active">全国概览</router-link>
          <router-link to="/cities" active-class="active">城市分析</router-link>
          <router-link to="/search" active-class="active">诉求检索</router-link>
          <router-link to="/notes" active-class="active">数据说明</router-link>
        </nav>
        <div class="header-meta">
          <span class="chip info">前端 v{{ appVersion }}</span>
          <span class="chip" :class="meta.versions ? 'info' : ''">
            {{ meta.versions ? '研究候选 · ' + (meta.versions.release_id ?? '') : '版本加载中' }}
          </span>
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
          数据版本 {{ meta.versions?.release_id ?? '—' }} · 统计口径 {{ meta.versions?.statistics_version ?? '—' }} ·
          标签体系 {{ meta.versions?.taxonomy_version ?? '—' }} ·
          审批状态 {{ meta.versions?.data_status ?? meta.versions?.approval_status ?? 'candidate_pending_approval' }} ·
          人工验证 PENDING_MANUAL_VALIDATION
        </p>
        <p class="tiny">
          研究候选系统：主题与性质标签为模型候选（同源 AI 盲标，非人工真值）；回复间隔非行政办结耗时；未知地域单列。
          案例声音以议题级聚合描述呈现，真实脱敏原声待逐条展示授权。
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
  box-shadow: var(--shadow-1);
}
.header-inner {
  max-width: var(--content-max); margin: 0 auto;
  height: var(--header-h);
  display: flex; align-items: center; gap: 22px;
  padding: 0 24px;
}
@media (max-width: 1280px) {
  .header-inner { gap: 12px; }
  .brand-logo { height: 24px; }
  .brand-text strong { font-size: 13px; }
  .main-nav a { padding: 7px 9px; font-size: 13px; }
}
@media (max-width: 1060px) {
  .brand-text { display: none; }
}
.brand { display: flex; align-items: center; gap: 10px; flex: 0 0 auto; text-decoration: none; }
.brand:hover { text-decoration: none; }
.brand-logo { height: 30px; width: auto; }
.brand-text strong { display: block; font-size: 15px; color: var(--c-ink); letter-spacing: .02em; white-space: nowrap; }
.brand-text small { display: block; font-size: 10px; color: var(--c-faint); letter-spacing: .08em; text-transform: uppercase; }
.main-nav { display: flex; gap: 2px; flex: 1 1 auto; min-width: 0; overflow-x: auto; scrollbar-width: none; }
.main-nav::-webkit-scrollbar { display: none; }
.main-nav a {
  color: #51637a; text-decoration: none;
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
.app-footer { background: var(--c-surface); border-top: 1px solid var(--c-line); margin-top: 30px; }
.footer-inner { max-width: var(--content-max); margin: 0 auto; padding: 12px 24px 16px; }
.footer-inner p { font-size: var(--text-xs); color: var(--c-muted); line-height: 1.7; }
.footer-inner .tiny { color: var(--c-faint); font-size: var(--text-2xs); }
@media (max-width: 900px) {
  .brand-text small { display: none; }
  .header-meta { display: none; }
}
</style>
