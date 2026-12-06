<script setup lang="ts">
import { AbortedError } from '../api/http'

defineProps<{
  loading?: boolean
  error?: string
  empty?: boolean
  emptyText?: string
  minHeight?: string | number
}>()
</script>

<template>
  <div class="async-block" :style="{ minHeight: typeof minHeight === 'number' ? minHeight + 'px' : (minHeight ?? '80px') }">
    <div v-if="loading" class="async-state">
      <span class="spinner" aria-hidden="true"></span>
      <span class="muted small">加载中…</span>
    </div>
    <div v-else-if="error" class="async-state error">
      <span class="chip bad">加载失败</span>
      <span class="small">{{ error }}</span>
      <slot name="retry" />
    </div>
    <div v-else-if="empty" class="async-state">
      <span class="muted small">{{ emptyText ?? '暂无数据' }}</span>
    </div>
    <slot v-else />
  </div>
</template>

<style scoped>
.async-block { position: relative; }
.async-state {
  display: flex; align-items: center; justify-content: center; gap: 10px;
  padding: 26px 10px; flex-wrap: wrap;
}
.async-state.error { color: var(--c-down); }
</style>
