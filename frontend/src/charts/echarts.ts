/** Shared ECharts registration (tree-shaken) + theme constants. */
import * as echarts from 'echarts/core'
import { BarChart, ScatterChart, EffectScatterChart, LineChart, MapChart, CustomChart } from 'echarts/charts'
import {
  GridComponent,
  TooltipComponent,
  LegendComponent,
  VisualMapComponent,
  GeoComponent,
  TitleComponent,
  DataZoomComponent,
  MarkLineComponent,
} from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'

echarts.use([
  BarChart,
  CustomChart,
  ScatterChart,
  EffectScatterChart,
  LineChart,
  MapChart,
  GridComponent,
  TooltipComponent,
  LegendComponent,
  VisualMapComponent,
  GeoComponent,
  TitleComponent,
  DataZoomComponent,
  MarkLineComponent,
  CanvasRenderer,
])

export { echarts }

export const chartColors = {
  series: '#437ba5',
  seriesLight: '#9db9d0',
  up: '#287a60',
  down: '#b74b4b',
  axis: '#cbd5e1',
  label: '#64748b',
  ink: '#172b3a',
}

export const tooltipBase = {
  backgroundColor: 'rgba(255,255,255,0.98)',
  borderColor: '#dbe3ea',
  borderWidth: 1,
  padding: [8, 12],
  textStyle: { color: '#172b3a', fontSize: 12, fontFamily: 'inherit' },
  extraCssText: 'box-shadow: 0 8px 24px rgba(23,43,58,.14); border-radius: 6px;',
}

let mapRegistered: Record<string, boolean> = {}

export async function ensureChinaMap(): Promise<void> {
  if (mapRegistered.china) return
  const resp = await fetch('/map/china_provinces.json')
  const geo = await resp.json()
  echarts.registerMap('china', geo)
  mapRegistered.china = true
}

export async function ensureProvinceMap(provinceAdcode: string): Promise<void> {
  const key = `prov-${provinceAdcode}`
  if (mapRegistered[key]) return
  // One shared city-level file; subset per province at registration time.
  const resp = await fetch('/map/china_cities.geojson')
  const geo = await resp.json()
  const features = (geo.features as { properties: { parent?: string } }[]).filter(
    (f) => String(f.properties?.parent ?? '').slice(0, 2) === provinceAdcode.slice(0, 2)
  )
  echarts.registerMap(key, { type: 'FeatureCollection', features } as never)
  mapRegistered[key] = true
}

export function disposeOnUnmount(inst: { dispose: () => void } | null): void {
  try {
    inst?.dispose()
  } catch {
    /* noop */
  }
}
