<script setup lang="ts">
import MapWorkbench from '../components/MapWorkbench.vue'
</script>

<template>
  <div class="home-page">
    <header class="home-head">
      <div>
        <h1>全国诉求地图</h1>
        <p class="muted small">
          选择季度与主题查看各地诉求分布；悬浮城市查看热点议题，点击进入城市季度简报。
        </p>
      </div>
      <p class="head-note tiny muted">研究候选版本 · 人工验证 PENDING_MANUAL_VALIDATION</p>
    </header>
    <MapWorkbench />
  </div>
</template>

<style scoped>
.home-head {
  display: flex; align-items: flex-end; justify-content: space-between; gap: 16px;
  margin-bottom: 12px; flex-wrap: wrap;
}
.home-head h1 { font-size: var(--text-2xl); letter-spacing: .01em; }
.home-head p { margin-top: 4px; max-width: 760px; }
.head-note { padding-bottom: 3px; }
</style>
