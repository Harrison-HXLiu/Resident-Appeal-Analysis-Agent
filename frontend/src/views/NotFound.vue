<script setup lang="ts">
import { useRouter } from 'vue-router'
const router = useRouter()
</script>

<template>
  <div class="nf">
    <p class="code num">404</p>
    <p class="muted">页面不存在或链接已失效。</p>
    <button class="btn primary" @click="router.push('/')">返回全国地图</button>
  </div>
</template>

<style scoped>
.nf { display: grid; place-content: center; gap: 12px; text-align: center; padding: 120px 20px; }
.code { font-size: 56px; font-weight: 600; color: var(--c-line-strong); margin: 0; }
</style>
