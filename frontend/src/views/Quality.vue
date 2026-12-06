<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { api, HttpError } from '../api/client'

const versions = ref<Record<string, any> | null>(null)
const coverage = ref<Record<string, any> | null>(null)
const classification = ref<Record<string, any> | null>(null)
const capabilities = ref<Record<string, any> | null>(null)
const error = ref<string | null>(null)

onMounted(async () => {
  try {
    const [v, c, q, cap] = await Promise.all([
      api.versions(),
      api.dictionaries('quarters').then(() => api.mapAggregate({ group_by: 'national' })),
      api.national(),
      api.capabilities()
    ])
    versions.value = v.data
    coverage.value = c.coverage ?? null
    classification.value = (q.data as any).overview ?? null
    capabilities.value = cap.data
  } catch (e) {
    error.value = e instanceof HttpError ? `${e.status} ${e.detail}` : String(e)
  }
})
</script>

<template>
  <h2>数据质量与能力</h2>
  <div v-if="error" class="card notice bad">{{ error }}</div>
  <div v-else class="stack">
    <div class="card" v-if="versions">
      <h3>数据版本</h3>
      <dl class="kv">
        <dt>release_id</dt><dd>{{ versions.release_id }}</dd>
        <dt>统计口径</dt><dd>{{ versions.statistics_version }}</dd>
        <dt>标签体系</dt><dd>{{ versions.taxonomy_version }}</dd>
        <dt>模板</dt><dd>{{ versions.template_version }}</dd>
        <dt>审批状态</dt><dd><span class="badge warn">{{ versions.approval_status }}</span></dd>
        <dt>人工验证</dt><dd><span class="badge warn">{{ versions.manual_validation }}</span></dd>
        <dt>统计截止</dt><dd>{{ versions.date_cutoff }}</dd>
        <dt>隐私版本</dt><dd>{{ versions.privacy_version }}</dd>
      </dl>
    </div>

    <div class="card" v-if="classification">
      <h3>统计与分类覆盖</h3>
      <dl class="kv">
        <dt>当前身份量</dt><dd>{{ (classification.identity_rows ?? 0).toLocaleString('zh-CN') }}</dd>
        <dt>统计可用记录</dt><dd>{{ (classification.current_identity_rows ?? 0).toLocaleString('zh-CN') }}</dd>
        <dt>确认重复排除</dt><dd>{{ (classification.duplicate_ingestion_rows ?? 0).toLocaleString('zh-CN') }}</dd>
        <dt>主题成功分类</dt><dd>{{ (classification.topic_ok_rows ?? 0).toLocaleString('zh-CN') }}</dd>
        <dt>ctype 成功分类</dt><dd>{{ (classification.ctype_ok_rows ?? 0).toLocaleString('zh-CN') }}</dd>
        <dt>可报告城市</dt><dd>{{ classification.distinct_reporting_city_ids }}</dd>
        <dt>未知地域</dt><dd>{{ (classification.unknown_geography_rows ?? 0).toLocaleString('zh-CN') }}</dd>
        <dt>未确认归属</dt><dd>{{ classification.unverified_geography_rows }}</dd>
        <dt>观测范围</dt><dd>{{ classification.observed_start }} → {{ classification.observed_end }}</dd>
      </dl>
      <p class="meta">{{ classification.denominator_note }}</p>
    </div>

    <div class="card" v-if="capabilities">
      <h3>能力清单</h3>
      <p class="meta">已启用：{{ Object.keys(capabilities.enabled || {}).join('、') }}</p>
      <p class="meta">
        已登记未启用：{{ Object.entries(capabilities.registered_not_enabled || {}).map(([k, v]) => `${k}=${v}`).join('、') }}
      </p>
      <p class="meta">{{ capabilities.note }}</p>
    </div>

    <div class="notice">
      模型质量：L1 Macro-F1 0.7283、L2 支持≥3 Macro-F1 0.6461、ctype 全量 Macro-F1 0.6442；
      参考来源为同源 AI 盲标，<strong>不是人工真值</strong>；人工验证 PENDING_MANUAL_VALIDATION。
    </div>
  </div>
</template>
