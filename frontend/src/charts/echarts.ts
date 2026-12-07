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
  label: '#5f6b77',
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

/** National map: Albers equal-area projection (aspectScale must be 1).
 *  Registered as `china_ea`, NOT `china`: ECharts injects a synthetic 南海诸岛
 *  region built from lon/lat degrees into any map named `china` that lacks a
 *  region of that name (coord/geo/fix/nanhai.js). On projected km coordinates
 *  that region lands far outside the real extent and inflates the bounding
 *  rect, which shrinks the main map. The inset is drawn by the separate `scs`
 *  chart instead. */
export async function ensureChinaMap(): Promise<void> {
  if (mapRegistered.china_ea) return
  const resp = await fetch('/map/china_provinces_ea.json')
  const geo = await resp.json()
  echarts.registerMap('china_ea', geo)
  mapRegistered.china_ea = true
}

/** Standalone South China Sea inset (projected, own local bounding box). */
export async function ensureScsMap(): Promise<void> {
  if (mapRegistered.scs) return
  const resp = await fetch('/map/south_china_sea.json')
  const geo = await resp.json()
  echarts.registerMap('scs', geo)
  mapRegistered.scs = true
}

/** Dev-only comparison scheme B: legacy lon/lat file with layoutCenter/LayoutSize.
 *  Kept under the name `china` on purpose so ECharts' lon/lat nanhai fix still
 *  applies — that is the legacy behaviour the A/B comparison is meant to show. */
export async function ensureChinaMapLegacy(): Promise<void> {
  if (mapRegistered.china_legacy) return
  const resp = await fetch('/map/china_provinces.json')
  const geo = await resp.json()
  echarts.registerMap('china', geo)
  mapRegistered.china_legacy = true
}

export async function ensureProvinceMap(provinceAdcode: string): Promise<void> {
  const key = `prov-${provinceAdcode}`
  if (mapRegistered[key]) return
  // One shared city-level file; subset per province at registration time.
  const resp = await fetch('/map/china_cities_ea.geojson')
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
