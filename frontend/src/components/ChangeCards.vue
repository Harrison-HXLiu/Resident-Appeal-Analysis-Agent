<script setup lang="ts">
import type { ChangeItem } from '../types'

defineProps<{ items: ChangeItem[] }>()

function fmtShare(v: number | null | undefined): string {
  return v === null || v === undefined ? '—' : `${v.toFixed(2)}%`
}
function fmtDelta(v: number): string {
  return Math.abs(v).toFixed(1)
}
</script>

<template>
  <div class="change-grid">
    <article v-for="it in items" :key="it.l2_id" class="change-card">
      <header>
        <span class="name" :title="it.l2_name">{{ it.l2_name }}</span>
        <span class="delta num" :class="it.direction === 'up' ? 'up' : it.direction === 'down' ? 'down' : 'flat'">
          <span aria-hidden="true">{{ it.direction === 'up' ? '↗' : it.direction === 'down' ? '↘' : '·' }}</span>
          {{ fmtDelta(it.diff_pp) }}
        </span>
      </header>
      <p class="shares num">
        {{ fmtShare(it.previous_share_pct) }} <span class="arrow">→</span> {{ fmtShare(it.current_share_pct) }}
      </p>
      <p class="tiny muted l1">{{ it.l1_name }}</p>
    </article>
  </div>
</template>

<style scoped>
.change-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 10px; }
.change-card {
  border: 1px solid var(--c-line);
  border-radius: var(--r-md);
  padding: 10px 14px 9px;
  background: var(--c-surface-soft);
}
.change-card header { display: flex; align-items: baseline; justify-content: space-between; gap: 8px; }
.change-card .name { font-weight: 600; font-size: var(--text-sm); line-height: 1.4; }
.delta { font-weight: 600; font-size: var(--text-sm); white-space: nowrap; }
.delta.up { color: var(--c-up); }
.delta.down { color: var(--c-down); }
.delta.flat { color: var(--c-muted); }
.shares { margin-top: 4px; font-size: var(--text-sm); color: var(--c-ink); }
.shares .arrow { color: var(--c-faint); margin: 0 2px; }
.l1 { margin-top: 1px; }
</style>
