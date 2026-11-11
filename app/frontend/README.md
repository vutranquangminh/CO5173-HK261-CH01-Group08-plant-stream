# Plant Stream Angular app

Angular 21 / PrimeNG / Apache ECharts dashboards for Production (BR1–2), Maintenance (BR3–4), Quality (BR5–6), and Supply (BR7–8). Requires Node22.12+ or24; dependencies are locked.

## Run

From app/frontend:

```bash
npm ci
npm start
```

Open http://127.0.0.1:4200. Routes: /production, /maintenance, /quality, /supply.

Default **Demo fixtures** is independent of the backend, clearly labelled and fixed to **29 October2026 / solution A**. Other dates and demoB return missing results, not copiedA values. These fixtures illustrate screens; they do not claim live monitoring or working Spark jobs.

Choose **Spring API** to call backend port8080 through the development proxy. Start the companion backend with dev profile for Cassandra or mock profile for explicit API fixtures. Backend issue#22 must be integrated before full app deployment. Errors stay errors; no automatic fallback to demo occurs. Provenance distinguishes API mock from Cassandra. Change proxy.conf.json if the backend target differs.

## Checks and build

```bash
npm run lint
npm run test:ci
npm run build
```

Tests cover request parameters, A/B isolation, plant time, missing data, API errors, four page contents and request cancellation. ECharts loads on demand. Output: dist/plant-stream-ui/browser/. A production host must provide SPA history fallback and reverse-proxy /api to Spring; the dev proxy is not part of the static build.

## Data behavior

- The UI reads stored metrics, never recalculates BR logic. A/B selects plant/plant_b in the backend.
- Dates use plant UTC+07. Health history reads four bounded6-hour ranges for a plant day.
- Alerts poll every2s while the page is visible, avoid overlap and cancel on filter/source/route changes. Historical rows do not establish current machine state or resolution.
- Unknown values display a dash. Missing inventory/dates and truncated reads are explicit.
- CAP/BOTTLE/SYRUP is a provisional query/demo catalogue, not an agreed BOM. Material units and alert numeric semantics remain producer contracts.
- Source changes clear previous data. Chart components receive prepared values and only format their display.
