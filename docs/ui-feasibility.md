# UI reuse feasibility audit

## Recommendation

Reuse a trimmed VMUI query page and its uPlot charts, with a small local API
adapter. Embed built static assets in the Rust binary. Keep the first version to
query/chart/table, metric/label completion, and collector/storage status.
This audit does not implement or browser-validate a UI.

Audited upstream snapshots:

- VictoriaMetrics: `3d0bb00cb7c03d5cf12272ed34d2c59198ca4f73`
- Prometheus: `3861d587c7070dff79ae7862d4735e35cfc82f6e`

Source links below refer to these snapshots, not floating branches.

## VMUI: confirmed findings

Source root: [app/vmui/packages/vmui](https://github.com/VictoriaMetrics/VictoriaMetrics/tree/3d0bb00cb7c03d5cf12272ed34d2c59198ca4f73/app/vmui/packages/vmui).

| Area | Source evidence and integration work |
| --- | --- |
| Queries | `src/hooks/useFetchQuery.ts` sends POST with URLSearchParams bodies, despite URL builders looking like GET. Change the adapter to our GET routes. |
| Instant parameters | `src/api/query-range.ts` always adds `step`; remove it for instant queries. Remove optional VM `nocache`/`trace` controls and parameters. Our strict API rejects these fields. |
| Result types | Query hook treats `data.result` as an array of series objects. Explicitly adapt scalar/string results; do not assume every successful Prometheus-shaped response renders correctly. |
| Completion | `src/hooks/useFetchQueryOptions.tsx` requests `/api/v1/label/__name__/values`, `/api/v1/labels`, and `/api/v1/label/{name}/values`, with `match[]`, `start`, `end`, `limit`. These APIs are currently absent. |
| Metric explorer | `src/api/explore-metrics.ts` uses label values for job, instance and metric names. Can reuse the same discovery endpoints. |
| Formatting | `usePrettifyQuery.ts` calls `/prettify-query`. Remove this action initially. |
| Bootstrap | Main layout requests `/vmui/config.json` and `/vmui/timezone`; dashboards fetch `/vmui/custom-dashboards`. Replace bootstrap with local defaults and remove dashboard initialization when trimming. |
| Routing/assets | `App.tsx` uses HashRouter; Vite uses relative asset base and emits `build/`. No server-side rendering or Node runtime is needed. |
| Extra pages | App statically imports cardinality, trace, active/top queries, raw export, alerts, relabel and other VM pages. Remove imports/routes/navigation and their initialization, not just visible menu links. |
| Query language | Built-in documentation/completion describes MetricsQL. Replace with supported PromQL guidance so the editor does not advertise unsupported syntax/functions. |

The hook executes queries within a panel sequentially. This does not guarantee
global serialization across panels, refreshes or aborted requests. Preserve our
single-query admission and expose 429/budget failures clearly. Browser abort does
not cancel backend evaluation. Respect the 1,000-step limit, but do not imply that
this alone guarantees admission: selected series, AST size and input samples also
contribute to the backend budget.

### Actual build check

In an isolated upstream checkout, using Node `v22.23.1`:

```sh
npm ci --ignore-scripts --no-audit --no-fund
npm run build
```

Both succeeded using the upstream package lock. Full, untrimmed output: 15 files,
854,811 bytes (about 835 KiB). Independently gzip-compressing each output file
produced 241,563 bytes total (about 236 KiB). This is neither a measured binary
size increase nor browser memory usage. No CDN is required for the built core
scripts/styles. Build output includes MetricsQL documentation and public files.

Warnings: React Router imports `use` and `useOptimistic` that Preact compat does
not export; Vite also warns about future native config loading and `__dirname`.
Successful bundling is not proof those router paths work. Browser startup,
navigation and query rendering remain acceptance checks before adopting the pin.
No upstream source files were modified for this build.

## Prometheus comparison

Source root: [web/ui](https://github.com/prometheus/prometheus/tree/3861d587c7070dff79ae7862d4735e35cfc82f6e/web/ui).

- Mantine UI's `src/api/api.ts` uses GET. `pages/query/Graph.tsx` sends the familiar
  query/start/end/step parameters, which is closer to our current range API.
- `pages/query/TableTab.tsx` adds `stats=true` for instant queries; our backend
  rejects this parameter. It still needs an adapter change.
- `mantine-ui/index.html` expects server replacement of readiness, agent mode,
  lookback, title and consoles placeholders. `ReadinessWrapper.tsx` can request
  `/-/ready`; bootstrap must be adapted.
- CodeMirror completion's `module/codemirror-promql/src/client/prometheus.ts`
  uses labels, label values, series and metadata APIs. Metric explorer also
  requests metadata. Full metadata needs stored HELP/TYPE information, not fake
  empty success responses.
- The documented script builds workspace modules `lezer-promql`, then
  `codemirror-promql`, then Mantine UI through pnpm. It is a reusable static UI,
  but its React/Mantine/Redux context and module build graph need integration.
- No Prometheus build or size measurement was performed. Dependency lists alone
  do not establish that its shipped UI is larger or slower than VMUI.

Prometheus is attractive for its native PromQL editor. VMUI is the preferred
first experiment because its standalone build has now been demonstrated and its
query/chart view can be retained while removing VM-specific pages. This is an
engineering judgment, not a measured comparison of completed forks.

## Licensing

Both projects use Apache-2.0. Reuse permits modification and redistribution,
including embedding assets, subject to retaining required license/copyright
attributions, marking modified upstream files and carrying applicable notices.
The license does not grant trademark rights; use prom-lite branding.

VictoriaMetrics's tracked non-vendor source tree has a root LICENSE and no
separate first-party NOTICE found by the tree inspection. Prometheus has both a
root LICENSE and NOTICE. Its historical NOTICE is not a substitute for auditing
the actual frontend dependency bundle.

Before distributing a fork, retain the upstream license and provenance, record
the pinned revision/local modifications, and collect the licenses/notices for
the npm dependencies actually shipped. That dependency-by-dependency notice
inventory is not completed by this feasibility audit.

## Scoped implementation and acceptance

1. Pin/vendor the selected UI source with attribution and a reproducible locked
   asset build; trim routes, bootstrap, branding and unsupported controls.
2. Add bounded discovery: `/api/v1/labels` and `/api/v1/label/{name}/values`
   (`__name__` covers metrics), including matcher/time/limit handling. Define
   accurate time filtering rather than silently treating the catalog as history.
   Reuse tsink matcher semantics and bound work under the store lock.
3. Adapt query requests/results; cap automatic resolution, show actual backend
   errors and distinguish unsupported features. Use existing `/api/targets` and
   `/api/status` for small status views rather than emulate VM status endpoints.
4. Embed local assets with correct MIME types and cache policy; serve a stable
   entry route and hash navigation. Users run only `prom-lite`, not a Node server.
5. Browser-check vector/scalar/string/matrix results, empty/error/nonfinite data,
   discovery, chart/table switching, refresh, restart, 429/budget errors, and
   absence of unwanted external or removed-feature requests. Measure the final
   binary increase and browser resource cost separately.

Repository runtime code and dependencies remain unchanged by this audit.
