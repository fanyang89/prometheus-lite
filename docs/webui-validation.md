# Web UI MVP validation

## Build and automated checks

- Node 22.23.1; pinned npm dependency lock, TypeScript check and Vite build pass.
- Two Node tests pass: sparse timestamp alignment/nonfinite gaps and scalar/string
  adaptation. Exporter-controlled strings are rendered through Preact text nodes.
- `cargo test --all-targets`: 63 regular tests pass; existing optional tests remain
  ignored. New HTTP coverage checks embedded HTML/JS/licenses, MIME/cache headers,
  missing assets/API routes, discovery filters/values/truncation/errors and restart.
- `cargo clippy --all-targets -- -D warnings`, `cargo fmt --check` and
  `git diff --check` pass.
- `cargo build --release --bin prom-lite` passes. The resulting binary is
  16,521,400 bytes on this Linux x86-64 toolchain. A comparable before/after binary
  size delta was not established; previous artifacts used different feature sets.

The generated static files total **178,504 bytes**; independently gzipped files
total **57,893 bytes** (not HTTP transfer measurements; the server serves raw files):

| File | Bytes |
| --- | ---: |
| index.html | 382 |
| JS bundle | 119,062 |
| CSS bundle | 21,171 |
| licenses.txt | 37,889 |

53 selected upstream files were compared byte-for-byte against the pinned VMUI
checkout. LineChart.tsx has the documented theme adaptation; utils/theme.ts has
only a trailing blank line removed. The
trimmed bundle builds without the React Router compatibility warnings observed
in the full upstream audit.

## Real browser acceptance

Playwright drove Chromium against a real collector at loopback port 19090 and a
local classic-text exporter at port 19100 (one-second scrapes). After a graceful
restart, the release binary was launched from `/tmp/opencode`, outside the source
tree, using the same data directory. No frontend development server was used.

Verified:

- `temperature` range query draws the vendored VMUI/uPlot canvas with retained
  samples; table shows 23; switching back recreates the chart without exceptions.
- Dragging the chart updates both UTC time inputs to the selected interval.
- Instant `1+2` displays 3, `1/0` displays +Inf, and a string containing HTML
  script markup is displayed literally rather than executed.
- Missing metrics display an empty-state message. `rate(` displays the actual
  backend parse error instead of stale results.
- Metric, label and value suggestions produce `temperature{room="lab"}`;
  executing that selector returns the exporter value.
- Status displays the target as UP, last scrape time, sample count and store stats.
- A 390-pixel status viewport has no document-level horizontal overflow.
- No page JavaScript exceptions or external requests were observed. The only
  final-run console error was the intentionally invalid query's HTTP 400.
- Requested paths were the embedded entry/assets, query/query_range, label
  discovery, targets and status. No VM configuration/dashboard/tenant requests.

## Scope of evidence

The browser checks above are interaction smoke tests, not a browser memory or
cross-browser benchmark. Automatic refresh and cancellation are implemented but
were not wall-clock/load validated. Backend blocking evaluation is not cancelled
by a browser abort. Existing single-query admission and application-level resource
limits still apply. Discovery is explicitly retained-catalog based and does not
claim time-range filtering. Full Prometheus compatibility and saved dashboards
remain outside this MVP.
