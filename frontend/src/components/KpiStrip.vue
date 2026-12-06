<script setup lang="ts">
defineProps<{
  items: { label: string; value: string; sub?: string; tone?: 'default' | 'muted' | 'alert' }[]
}>()
</script>

<template>
  <dl class="kpi-strip">
    <div v-for="it in items" :key="it.label" class="kpi" :class="it.tone">
      <dt>{{ it.label }}</dt>
      <dd class="num">{{ it.value }}</dd>
      <dd v-if="it.sub" class="sub">{{ it.sub }}</dd>
    </div>
  </dl>
</template>

<style scoped>
.kpi-strip {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 0;
  margin: 0;
  background: var(--c-surface);
  border: 1px solid var(--c-line);
  border-radius: var(--r-lg);
  box-shadow: var(--shadow-1);
  overflow-x: auto;
}
.kpi {
  padding: 12px 18px;
  border-right: 1px solid var(--c-line);
  min-width: 0;
}
.kpi:last-child { border-right: 0; }
dt { font-size: var(--text-xs); color: var(--c-muted); white-space: nowrap; }
dd { margin: 2px 0 0; }
dd.num {
  font-size: clamp(17px, 1.35vw, 22px); font-weight: 600; letter-spacing: -0.01em;
  white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
}
dd.sub { font-size: var(--text-2xs); color: var(--c-faint); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.kpi.alert dd.num { color: var(--c-warn); }
.kpi.muted dd.num { color: var(--c-muted); font-weight: 500; }
@media (max-width: 760px) {
  .kpi-strip { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .kpi:nth-child(2n) { border-right: 0; }
  .kpi:nth-child(-n + 2) { border-bottom: 1px solid var(--c-line); }
  dd.num { font-size: 17px; white-space: normal; overflow: visible; line-height: 1.4; }
  dd.sub { white-space: normal; overflow: visible; line-height: 1.5; }
}
</style>
