import { createRouter, createWebHistory } from 'vue-router'
import HomeMap from './views/HomeMap.vue'
import Cities from './views/Cities.vue'
import CityReport from './views/CityReport.vue'
import SearchView from './views/SearchView.vue'
import CityProfileView from './views/CityProfileView.vue'
import AppealSearch from './views/AppealSearch.vue'
import DataNotes from './views/DataNotes.vue'
import NotFound from './views/NotFound.vue'

export const router = createRouter({
  history: createWebHistory(),
  routes: [
    { path: '/', component: HomeMap, meta: { title: '全国概览' } },
    { path: '/cities', component: Cities, meta: { title: '城市分析' } },
    { path: '/report/:cityId/:quarter', component: CityReport, props: true, meta: { title: '城市简报' } },
    { path: '/search', component: SearchView, meta: { title: '总报告' } },
    { path: '/city-profile', component: CityProfileView, meta: { title: '六维城市画像' } },
    { path: '/city-profiles', redirect: '/city-profile' },
    { path: '/appeals', component: AppealSearch, meta: { title: '诉求检索' } },
    { path: '/notes', component: DataNotes, meta: { title: '数据说明' } },
    { path: '/:pathMatch(.*)*', component: NotFound, meta: { title: '未找到' } },
  ],
  scrollBehavior(_to, _from, saved) {
    return saved ?? { top: 0 }
  },
})

router.afterEach((to) => {
  const base = '全国居民政策诉求研究平台'
  document.title = to.meta?.title ? `${to.meta.title as string} · ${base}` : base
})
