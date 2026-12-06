<script setup lang="ts">
import MapWorkbench from '../components/MapWorkbench.vue'
</script>

<template>
  <div class="home-page">
    <header class="home-head">
      <div>
        <h1>全国诉求分布与城市洞察</h1>
        <p class="muted small">
          以全国地图为核心入口：选择季度与主题，悬浮城市查看热点议题，点击进入城市季度简报。
        </p>
      </div>
      <p class="head-note tiny muted">
        数据为研究候选版本 · 人工验证 PENDING_MANUAL_VALIDATION
      </p>
    </header>
    <MapWorkbench />
  </div>
</template>

<style scoped>
.home-head {
  display: flex; align-items: flex-end; justify-content: space-between; gap: 16px;
  margin-bottom: 10px; flex-wrap: wrap;
}
.home-head h1 { font-size: var(--text-xl); }
.home-head p { margin-top: 4px; max-width: 760px; }
.head-note { padding-bottom: 2px; }
</style>
