import { createRouter, createWebHistory } from 'vue-router'
import Home from './views/Home.vue'
import Cities from './views/Cities.vue'
import CityReport from './views/CityReport.vue'
import Quality from './views/Quality.vue'

export const router = createRouter({
  history: createWebHistory(),
  routes: [
    { path: '/', component: Home },
    { path: '/cities', component: Cities },
    { path: '/report/:cityId/:quarter', component: CityReport, props: true },
    { path: '/quality', component: Quality }
  ]
})
