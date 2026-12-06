<script setup lang="ts">
import { computed } from 'vue'

const props = defineProps<{
  items: { id: string; name: string; value: number; sharePct?: number | null; meta?: string }[]
  max?: number
  activeId?: string | null
  formatValue?: (v: number) => string
}>()

const emit = defineEmits<{ (e: 'select', id: string): void }>()

const maxValue = computed(() => props.max ?? Math.max(1, ...props.items.map((i) => i.value)))

function onKey(ev: KeyboardEvent, id: string) {
  if (ev.key === 'Enter' || ev.key === ' ') {
    ev.preventDefault()
    emit('select', id)
  }
}
</script>

<template>
  <ol class="bar-list">
    <li
      v-for="(it, idx) in items"
      :key="it.id"
      role="button"
      tabindex="0"
      :aria-label="`${it.name} ${it.value.toLocaleString('zh-CN')} 条，查看城市简报`"
      :class="{ clickable: true, active: it.id === activeId }"
      @click="emit('select', it.id)"
      @keydown="onKey($event, it.id)"
    >
      <span class="rank num">{{ String(idx + 1).padStart(2, '0') }}</span>
      <span class="label" :title="it.name">{{ it.name }}</span>
      <span class="track" aria-hidden="true">
        <span class="fill" :style="{ width: (it.value / maxValue * 100).toFixed(1) + '%' }"></span>
      </span>
      <span class="value num">{{ formatValue ? formatValue(it.value) : it.value.toLocaleString('zh-CN') }}</span>
      <span v-if="it.sharePct !== undefined && it.sharePct !== null" class="share num">{{ it.sharePct.toFixed(2) }}%</span>
      <span v-else class="share"></span>
    </li>
  </ol>
</template>

<style scoped>
.bar-list { list-style: none; margin: 0; padding: 0; }
.bar-list li {
  display: grid;
  grid-template-columns: 26px minmax(90px, max-content) 1fr 76px 62px;
  gap: 10px; align-items: center;
  padding: 5px 2px;
  border-radius: var(--r-sm);
}
.bar-list li.clickable { cursor: pointer; }
.bar-list li.clickable:hover { background: var(--c-surface-soft); }
.bar-list li.active { background: var(--c-info-bg); }
.rank { color: var(--c-faint); font-size: var(--text-xs); }
.label { font-size: var(--text-sm); color: var(--c-ink); max-width: 220px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.track { height: 10px; background: #eef2f6; border-radius: 3px; overflow: hidden; }
.fill { display: block; height: 100%; background: var(--c-chart); border-radius: 3px; }
.value { text-align: right; font-size: var(--text-sm); }
.share { text-align: right; font-size: var(--text-xs); color: var(--c-muted); }
</style>
