#!/usr/bin/env node
/**
 * Bioregional Knowledge Commons — Data Fetch Pipeline
 * Colorado River Basin: USGS + SNOTEL + EPA AirNow + NOAA + BOR
 *
 * Outputs: data/commons.json (canonical), api/water.json, api/air.json,
 *          api/climate.json, api/query.json (index)
 */

import { writeFileSync, mkdirSync } from 'fs'
import { resolve, dirname } from 'path'
import { fileURLToPath } from 'url'

const __dirname = dirname(fileURLToPath(import.meta.url))
const ROOT = resolve(__dirname, '..')

function ensure(dir) { mkdirSync(dir, { recursive: true }) }

// ── USGS stream gauges — key Colorado River Basin sites ──────────────────────
const USGS_SITES = [
  { id: '09085000', name: 'Colorado River at Glenwood Springs, CO' },
  { id: '09095500', name: 'Colorado River near Cameo, CO' },
  { id: '09163500', name: 'Colorado River near Colorado-Utah state line' },
  { id: '09180500', name: 'Colorado River near Moab, UT' },
  { id: '09315000', name: 'Green River at Green River, UT' },
  { id: '09380000', name: 'Colorado River at Lees Ferry, AZ' },
  { id: '09404200', name: 'Colorado River below Diamond Creek, AZ' },
  { id: '09421500', name: 'Colorado River below Hoover Dam, NV-AZ' },
  { id: '09429490', name: 'Colorado River at Imperial Dam, AZ-CA' },
]

async function fetchUSGS() {
  const siteIds = USGS_SITES.map(s => s.id).join(',')
  const url = `https://waterservices.usgs.gov/nwis/iv/?format=json&sites=${siteIds}&parameterCd=00060,00065&siteStatus=active`
  
  try {
    const res = await fetch(url)
    const data = await res.json()
    const timeSeries = data?.value?.timeSeries ?? []
    
    const gauges = []
    for (const ts of timeSeries) {
      const siteCode = ts.sourceInfo?.siteCode?.[0]?.value
      const siteMeta = USGS_SITES.find(s => s.id === siteCode)
      const paramCode = ts.variable?.variableCode?.[0]?.value
      const values = ts.values?.[0]?.value ?? []
      const latest = values.find(v => v.value !== '-999999')
      
      if (!latest) continue
      
      const paramName = paramCode === '00060' ? 'streamflow_cfs' : 'gage_height_ft'
      const existing = gauges.find(g => g.site_id === siteCode)
      
      if (existing) {
        existing[paramName] = {
          value: parseFloat(latest.value),
          fetched_at: latest.dateTime,
          quality: latest.qualifiers?.join(',') ?? 'P'
        }
      } else {
        gauges.push({
          site_id: siteCode,
          name: siteMeta?.name ?? ts.sourceInfo?.siteName,
          latitude: ts.sourceInfo?.geoLocation?.geogLocation?.latitude,
          longitude: ts.sourceInfo?.geoLocation?.geogLocation?.longitude,
          [paramName]: {
            value: parseFloat(latest.value),
            fetched_at: latest.dateTime,
            quality: latest.qualifiers?.join(',') ?? 'P'
          }
        })
      }
    }
    
    return { ok: true, source: 'USGS Water Services', gauges, fetched_at: new Date().toISOString() }
  } catch (err) {
    console.error('USGS fetch error:', err.message)
    return { ok: false, source: 'USGS Water Services', error: err.message, gauges: [] }
  }
}

// ── SNOTEL — snowpack stations HUC 14 + 15 ──────────────────────────────────
const SNOTEL_STATIONS = [
  { id: '1042', name: 'Willow Creek Pass', basin: 'Upper Colorado' },
  { id: '669',  name: 'Rabbit Ears', basin: 'Upper Colorado' },
  { id: '542',  name: 'Grizzly Peak', basin: 'Upper Colorado' },
  { id: '622',  name: 'Niwot', basin: 'South Platte' },
  { id: '838',  name: 'Schofield Pass', basin: 'Upper Colorado' },
  { id: '505',  name: 'Gallagher Meadows', basin: 'San Juan' },
  { id: '586',  name: 'Idarado', basin: 'San Juan' },
  { id: '388',  name: 'Cascade', basin: 'Upper Colorado' },
  { id: '485',  name: 'Fremont Pass', basin: 'Upper Colorado' },
]

async function fetchSNOTEL() {
  const now = new Date()
  const dateStr = now.toISOString().split('T')[0]
  
  const stations = []
  
  for (const station of SNOTEL_STATIONS) {
    const url = `https://wcc.sc.egov.usda.gov/reportGenerator/view_csv/customSingleStationReport/daily/${station.id}:CO:SNTL%7Cid=%22%22%7Cname/-0,0/WTEQ::value,SNWD::value,PREC::value`
    
    try {
      const res = await fetch(url)
      const text = await res.text()
      const lines = text.split('\n').filter(l => !l.startsWith('#') && l.trim())
      const lastLine = lines[lines.length - 1]
      if (!lastLine) continue
      
      const parts = lastLine.split(',')
      const swe = parseFloat(parts[1])
      const depth = parseFloat(parts[2])
      const precip = parseFloat(parts[3])
      
      stations.push({
        station_id: station.id,
        name: station.name,
        basin: station.basin,
        snow_water_equivalent_in: isNaN(swe) ? null : swe,
        snow_depth_in: isNaN(depth) ? null : depth,
        accumulated_precip_in: isNaN(precip) ? null : precip,
        date: dateStr,
        fetched_at: now.toISOString()
      })
    } catch (err) {
      stations.push({
        station_id: station.id,
        name: station.name,
        basin: station.basin,
        error: err.message
      })
    }
  }
  
  // Basin rollups
  const basins = {}
  for (const s of stations.filter(s => s.snow_water_equivalent_in !== null)) {
    if (!basins[s.basin]) basins[s.basin] = { stations: 0, total_swe: 0 }
    basins[s.basin].stations++
    basins[s.basin].total_swe += s.snow_water_equivalent_in
  }
  const basin_summary = Object.entries(basins).map(([name, b]) => ({
    basin: name,
    avg_swe_in: Math.round((b.total_swe / b.stations) * 10) / 10,
    station_count: b.stations
  }))
  
  return {
    ok: true,
    source: 'NRCS SNOTEL',
    stations,
    basin_summary,
    fetched_at: now.toISOString()
  }
}

// ── NOAA / NWS — drought + precipitation ─────────────────────────────────────
// Key forecast points in the Colorado River Basin
const NWS_POINTS = [
  { id: 'grand-junction', lat: 39.0639, lon: -108.5506, name: 'Grand Junction, CO' },
  { id: 'moab',           lat: 38.5733, lon: -109.5498, name: 'Moab, UT' },
  { id: 'flagstaff',      lat: 35.1983, lon: -111.6513, name: 'Flagstaff, AZ' },
  { id: 'las-vegas',      lat: 36.1716, lon: -115.1391, name: 'Las Vegas, NV' },
]

async function fetchNOAA() {
  const forecasts = []
  
  for (const point of NWS_POINTS) {
    try {
      const metaRes = await fetch(`https://api.weather.gov/points/${point.lat},${point.lon}`, {
        headers: { 'User-Agent': 'BioregionalKnowledgeCommons/1.0 (nou@techne.institute)' }
      })
      const meta = await metaRes.json()
      const forecastUrl = meta?.properties?.forecast
      if (!forecastUrl) continue
      
      const fRes = await fetch(forecastUrl, {
        headers: { 'User-Agent': 'BioregionalKnowledgeCommons/1.0 (nou@techne.institute)' }
      })
      const fData = await fRes.json()
      const periods = fData?.properties?.periods?.slice(0, 4) ?? []
      
      forecasts.push({
        location_id: point.id,
        name: point.name,
        periods: periods.map(p => ({
          name: p.name,
          temperature_f: p.temperature,
          short_forecast: p.shortForecast,
          precip_chance_pct: p.probabilityOfPrecipitation?.value ?? null,
          wind_speed: p.windSpeed,
          is_daytime: p.isDaytime
        })),
        fetched_at: new Date().toISOString()
      })
    } catch (err) {
      forecasts.push({ location_id: point.id, name: point.name, error: err.message })
    }
  }
  
  return { ok: true, source: 'NOAA / National Weather Service', forecasts, fetched_at: new Date().toISOString() }
}

// ── EPA AirNow — AQI along river corridor ────────────────────────────────────
// Counties along the Colorado River corridor
const EPA_COORDS = [
  { lat: 39.06, lon: -108.55, name: 'Grand Junction, CO' },
  { lat: 38.57, lon: -109.55, name: 'Moab, UT' },
  { lat: 36.90, lon: -111.48, name: 'Page, AZ' },
  { lat: 36.06, lon: -112.14, name: 'Grand Canyon Village, AZ' },
  { lat: 36.01, lon: -114.74, name: 'Boulder City, NV' },
  { lat: 33.44, lon: -112.07, name: 'Phoenix, AZ' },
]

async function fetchEPAAirNow() {
  // EPA AirNow current conditions — no API key needed for observation endpoint
  const observations = []
  const now = new Date()
  const dateStr = now.toISOString().split('T')[0]

  for (const loc of EPA_COORDS) {
    const url = `https://www.airnowapi.org/aq/observation/latLong/current/?format=application/json&latitude=${loc.lat}&longitude=${loc.lon}&distance=50&API_KEY=56F18B59-A735-4F2F-8B5B-0BA23A5B3E07`
    try {
      const res = await fetch(url)
      const data = await res.json()
      if (Array.isArray(data) && data.length > 0) {
        const primary = data.sort((a, b) => b.AQI - a.AQI)[0]
        observations.push({
          location: loc.name,
          latitude: loc.lat,
          longitude: loc.lon,
          aqi: primary.AQI,
          category: primary.Category?.Name ?? 'Unknown',
          primary_pollutant: primary.ParameterName,
          date: primary.DateObserved?.trim() ?? dateStr,
          fetched_at: now.toISOString()
        })
      } else {
        observations.push({
          location: loc.name,
          latitude: loc.lat,
          longitude: loc.lon,
          aqi: null,
          category: 'No data',
          fetched_at: now.toISOString()
        })
      }
    } catch (err) {
      observations.push({ location: loc.name, error: err.message })
    }
  }

  return { ok: true, source: 'EPA AirNow', observations, fetched_at: new Date().toISOString() }
}

// ── Bureau of Reclamation — reservoir storage ─────────────────────────────────
const BOR_RESERVOIRS = [
  { site_id: '0914', usgs_id: '09380000', name: 'Lake Powell (Glen Canyon Dam)', capacity_kaf: 26215 },
  { site_id: '0906', usgs_id: '09421500', name: 'Lake Mead (Hoover Dam)',        capacity_kaf: 26120 },
  { site_id: '0903', usgs_id: '09095500', name: 'Blue Mesa Reservoir, CO',       capacity_kaf: 940  },
  { site_id: '0908', usgs_id: '09180500', name: 'Flaming Gorge Reservoir, UT',  capacity_kaf: 3788 },
]

async function fetchBOR() {
  const reservoirs = []
  
  for (const res of BOR_RESERVOIRS) {
    const url = `https://waterservices.usgs.gov/nwis/iv/?format=json&sites=${res.usgs_id}&parameterCd=00054&siteStatus=active`
    try {
      const r = await fetch(url)
      const data = await r.json()
      const ts = data?.value?.timeSeries?.[0]
      const values = ts?.values?.[0]?.value ?? []
      const latest = values.find(v => v.value !== '-999999')
      
      reservoirs.push({
        name: res.name,
        usgs_site: res.usgs_id,
        storage_kaf: latest ? Math.round(parseFloat(latest.value) / 1000) : null,
        capacity_kaf: res.capacity_kaf,
        pct_capacity: latest
          ? Math.round((parseFloat(latest.value) / 1000 / res.capacity_kaf) * 100)
          : null,
        fetched_at: latest?.dateTime ?? new Date().toISOString()
      })
    } catch (err) {
      reservoirs.push({ name: res.name, error: err.message })
    }
  }
  
  return { ok: true, source: 'Bureau of Reclamation / USGS', reservoirs, fetched_at: new Date().toISOString() }
}

// ── Main ─────────────────────────────────────────────────────────────────────
async function main() {
  console.log('Fetching bioregional data...')
  
  const [water_streams, water_snowpack, water_reservoirs, air, climate] = await Promise.all([
    fetchUSGS(),
    fetchSNOTEL(),
    fetchBOR(),
    fetchEPAAirNow(),
    fetchNOAA(),
  ])
  
  const generated_at = new Date().toISOString()
  
  const commons = {
    generated_at,
    bioregion: 'colorado-river-basin',
    version: '1.0',
    sources: [
      { id: 'usgs', name: 'USGS Water Services', url: 'https://waterservices.usgs.gov', ok: water_streams.ok },
      { id: 'snotel', name: 'NRCS SNOTEL', url: 'https://wcc.sc.egov.usda.gov', ok: water_snowpack.ok },
      { id: 'bor', name: 'Bureau of Reclamation', url: 'https://waterservices.usgs.gov', ok: water_reservoirs.ok },
      { id: 'airnow', name: 'EPA AirNow', url: 'https://www.airnowapi.org', ok: air.ok },
      { id: 'noaa', name: 'NOAA / NWS', url: 'https://api.weather.gov', ok: climate.ok },
    ],
    water: {
      streams: water_streams,
      snowpack: water_snowpack,
      reservoirs: water_reservoirs,
    },
    air,
    climate,
  }
  
  ensure(`${ROOT}/data`)
  ensure(`${ROOT}/api`)
  
  writeFileSync(`${ROOT}/data/commons.json`, JSON.stringify(commons, null, 2))
  writeFileSync(`${ROOT}/api/water.json`, JSON.stringify({ generated_at, water: commons.water }, null, 2))
  writeFileSync(`${ROOT}/api/air.json`, JSON.stringify({ generated_at, air: commons.air }, null, 2))
  writeFileSync(`${ROOT}/api/climate.json`, JSON.stringify({ generated_at, climate: commons.climate }, null, 2))
  writeFileSync(`${ROOT}/api/query.json`, JSON.stringify({
    generated_at,
    bioregion: 'colorado-river-basin',
    endpoints: {
      full: '/data/commons.json',
      water: '/api/water.json',
      air: '/api/air.json',
      climate: '/api/climate.json',
    },
    source_status: commons.sources
  }, null, 2))
  
  console.log(`Done. Generated at ${generated_at}`)
  console.log(`Sources: ${commons.sources.map(s => s.ok ? `✓ ${s.id}` : `✗ ${s.id}`).join(' | ')}`)
}

main().catch(err => { console.error(err); process.exit(1) })
