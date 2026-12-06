<script setup lang="ts">
</script>

<template>
  <header class="topbar">
    <div class="inner">
      <h1>RADS 居民政治诉求分析</h1>
      <nav>
        <router-link to="/">全国总览</router-link>
        <router-link to="/cities">城市与筛选</router-link>
        <router-link to="/quality">数据质量</router-link>
      </nav>
    </div>
  </header>
  <main class="container">
    <router-view />
  </main>
</template>
