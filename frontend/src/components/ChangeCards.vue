<script setup lang="ts">
import type { ChangeItem } from '../types'

defineProps<{ items: ChangeItem[] }>()

function fmtShare(v: number | null): string {
  return v === null || v === undefined ? '—' : `${v.toFixed(2)}%`
}
</script>

<template>
  <div class="change-grid">
    <article v-for="it in items" :key="it.l2_id" class="change-card">
      <header>
        <span class="name" :title="it.l2_name">{{ it.l2_name }}</span>
        <span class="l1 tiny muted">{{ it.l1_name }}</span>
      </header>
      <div class="shares num">
        <span class="prev">{{ fmtShare(it.previous_share_pct) }}</span>
        <span class="arrow" aria-hidden="true">→</span>
        <span class="cur">{{ fmtShare(it.current_share_pct) }}</span>
      </div>
      <div class="delta" :class="it.diff_pp > 0 ? 'up' : 'down'">
        <span aria-hidden="true">{{ it.diff_pp > 0 ? '↗' : '↘' }}</span>
        <span class="num">{{ it.diff_pp > 0 ? '+' : '' }}{{ it.diff_pp.toFixed(2) }}pp</span>
        <span class="tiny">{{ it.diff_pp > 0 ? '占比上升' : '占比下降' }}</span>
      </div>
    </article>
  </div>
</template>

<style scoped>
.change-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; }
.change-card {
  border: 1px solid var(--c-line);
  border-radius: var(--r-md);
  padding: 12px 14px;
  background: var(--c-surface);
}
.change-card header { display: flex; align-items: baseline; gap: 8px; justify-content: space-between; }
.change-card .name { font-weight: 600; font-size: var(--text-sm); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.shares { display: flex; align-items: baseline; gap: 8px; margin-top: 6px; font-size: var(--text-lg); }
.shares .prev { color: var(--c-muted); font-size: var(--text-sm); }
.shares .arrow { color: var(--c-faint); }
.delta { display: flex; align-items: baseline; gap: 6px; margin-top: 4px; font-weight: 600; }
.delta.up { color: var(--c-up); }
.delta.down { color: var(--c-down); }
.delta .tiny { font-weight: 400; color: var(--c-muted); }
</style>
