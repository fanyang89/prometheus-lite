# Embedded web UI

Run `prom-lite localhost:9100`, then open `http://127.0.0.1:9090/`.
The release binary embeds the checked-in `dist/` files. Rust-only builds require
no Node installation and serving does not read assets from disk.

## Build and development

Node 22.23.1 was used for validation. From this directory:

```sh
npm ci --ignore-scripts --no-audit --no-fund
npm test
npm run build
```

Commit source, package lock, and regenerated `dist/` together. The build runs
TypeScript checking, Vite, then license generation. `cargo build --release` at the
repository root embeds the output; it never downloads frontend dependencies.
`npm run dev` proxies `/api` to the collector at `127.0.0.1:9090`.

## Reused VMUI source

`src/vmui/` is a selected dependency closure from
[VictoriaMetrics VMUI](https://github.com/VictoriaMetrics/VictoriaMetrics/tree/3d0bb00cb7c03d5cf12272ed34d2c59198ca4f73/app/vmui/packages/vmui/src),
revision **3d0bb00cb7c03d5cf12272ed34d2c59198ca4f73**. Original relative paths are
preserved. The Apache-2.0 license is in `VMUI-LICENSE`.

Reused functionality includes the Preact/uPlot line chart, aligned-series
presentation, axis/number formatting, series statistics/colors, drag/pinch/key
zoom, sticky tooltips, button/icons and associated styles/types. Locally authored
`main.tsx` provides a smaller application shell and connects these components to
the collector API. `data.ts` aligns sparse samples and adapts scalar/string results.

Modification to upstream source:

- `components/Chart/Line/LineChart/LineChart.tsx`: replace the VMUI application
  theme context with a fixed light theme.
- `utils/theme.ts`: remove one trailing blank line; no behavior change.
  All other copied files are unchanged.

VMUI routing, tenant/server selection, dashboard initialization, tracing, raw
export, alerts, cardinality pages, MetricsQL documentation and query requests are
not included. The resulting application has no React Router dependency, no VM
bootstrap requests and no external runtime service or CDN dependency.

`scripts/licenses.mjs` collects upstream and production npm dependency license
texts into `dist/licenses.txt`, served at `/licenses.txt`. Build-tool dependencies
are not shipped in the browser bundle. Recheck this inventory when updating pins.

## MVP behavior

- Explicit Run (or Ctrl/Cmd+Enter), instant/range modes, UTC time controls,
  numeric step, optional 30-second refresh, request cancellation and URL sharing.
- Range chart/table/JSON; instant vector, scalar, string or matrix results.
  Nonfinite numeric values remain strings in table/JSON and become chart gaps.
- Charts cap display at 100 series and tables at 1,000 samples, with visible
  truncation notices; JSON retains the complete bounded server response.
- Metric and label/value suggestions with a selector builder. Suggestions use
  retained identities rather than samples in the chosen query range.
- Target health/errors and storage statistics from existing collector endpoints.

Chart selection changes the time inputs; press Run to fetch that selected range.
Auto-refresh is paused on the status page and never overlaps a request initiated
by this UI. Cancelling a browser request does not stop blocking backend evaluation;
a following request may receive 429. Backend errors are shown verbatim as text.
There is no saved dashboard or full syntax-aware PromQL editor in this MVP.

## Discovery API contract

`GET /api/v1/labels` and `GET /api/v1/label/{name}/values` return Prometheus-shaped
success/error envelopes. `__name__` supplies metric names. Optional parameters:

- One `match[]`: an instant-vector selector, evaluated by tsink's matcher logic.
- `limit`: 1..1000, default 1000. Sorted unique results; explicit `warnings` when
  truncated. Narrow the selector to retrieve other values.

The catalog is bounded by the collector's existing maximum 100,000 retained
identities. Discovery shares query admission, copies identities under the store
lock and performs matching after releasing it; no chunk IO occurs. Time filters,
multiple `match[]`, expressions and unknown parameters are rejected, not silently
ignored. This is retained-catalog discovery, not full Prometheus discovery or
Grafana compatibility. No fake HELP/TYPE metadata is exposed.

## Verification

- `npm test`: sparse timestamp alignment, nonfinite gaps, scalar/string shapes.
- `npm run build`: typecheck, bundle and license generation.
- `cargo test --all-targets`: includes HTTP asset MIME/cache/404 checks, discovery
  values/filtering/truncation/errors and assets/catalog after collector restart.
- Browser acceptance uses a real collector and exporter: range chart, instant
  vector/scalar/string, empty/error results, selector completion, status, and
  same-origin requests. Final validation details are in `docs/webui-validation.md`.
