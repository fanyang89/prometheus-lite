import { render } from "preact";
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import "./vmui/constants/dayjsPlugins";
import "./vmui/styles/style.scss";
import LineChart from "./vmui/components/Chart/Line/LineChart/LineChart";
import useElementSize from "./vmui/hooks/useElementSize";
import { getSeriesItemContext } from "./vmui/utils/uplot/series";
import { align, getJSON, rowsOf, type Result } from "./data";
import "./style.css";

const yaxis = { limits: { enable: false, range: { "1": [0, 0] as [number, number] } } };
const initial = new URLSearchParams(location.hash.slice(1));
const dateInput = (seconds: number) => new Date(seconds * 1000).toISOString().slice(0, 19);

function Chart({ result, period, zoom }: { result: Result; period: { start: number; end: number; step: string }; zoom: (p: {from: Date; to: Date}) => void }) {
  const [ref, size] = useElementSize();
  const metrics = useMemo(() => rowsOf(result).slice(0, 100).map(row => ({ metric: row.metric, values: row.values || [], group: 1 })), [result]);
  const data = useMemo(() => align(metrics), [metrics]);
  const series = useMemo(() => [{}, ...metrics.map(getSeriesItemContext(metrics, [], []))], [metrics]);
  return <div ref={ref} class="chart">{size.width > 0 && <LineChart data={data} metrics={metrics} period={{ ...period, date: dateInput(period.end) }} series={series} yaxis={yaxis} layoutSize={size} height={360} setPeriod={zoom}/>}</div>;
}

function App() {
  const [page, setPage] = useState("query");
  const [query, setQuery] = useState(initial.get("query") || "up");
  const [mode, setMode] = useState(initial.get("mode") === "instant" ? "instant" : "range");
  const [duration, setDuration] = useState(initial.get("duration") || "900");
  const [end, setEnd] = useState(initial.get("end") || "");
  const [start, setStart] = useState(initial.get("start") || "");
  const [step, setStep] = useState(initial.get("step") || "30");
  const [view, setView] = useState("chart");
  const [result, setResult] = useState<Result>();
  const [period, setPeriod] = useState({ start: 0, end: 0, step: "30" });
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [executed, setExecuted] = useState("");
  const [refresh, setRefresh] = useState(false);
  const controller = useRef<AbortController>();
  const running = useRef(false);
  const [catalog, setCatalog] = useState<string[]>([]);
  const [labels, setLabels] = useState<string[]>([]);
  const [values, setValues] = useState<string[]>([]);
  const [metric, setMetric] = useState("");
  const [label, setLabel] = useState("");
  const [labelValue, setLabelValue] = useState("");
  const [discoveryError, setDiscoveryError] = useState("");
  const [discoveryWarning, setDiscoveryWarning] = useState("");
  const [status, setStatus] = useState<any>();
  const [targets, setTargets] = useState<any[]>([]);
  const [statusError, setStatusError] = useState("");

  async function run() {
    if (running.current) return;
    running.current = true; setBusy(true); setError(""); setResult(undefined);
    const c = new AbortController(); controller.current = c;
    try {
      const to = end ? Date.parse(end + "Z") / 1000 : Date.now() / 1000;
      const from = start ? Date.parse(start + "Z") / 1000 : to - Number(duration);
      const resolution = Number(step);
      if (!query.trim()) throw new Error("Enter a PromQL expression.");
      if (!Number.isFinite(to) || !Number.isFinite(from) || from > to || from < 0) throw new Error("Invalid time range.");
      if (mode === "range" && (!Number.isFinite(resolution) || resolution <= 0 || (to - from) / resolution >= 1000)) throw new Error("Use a positive step and at most 1,000 evaluation times.");
      const params = new URLSearchParams({ query });
      if (mode === "range") { params.set("start", String(from)); params.set("end", String(to)); params.set("step", step); }
      else params.set("time", String(to));
      const body = await getJSON(`/api/v1/${mode === "range" ? "query_range" : "query"}?${params}`, c.signal);
      setPeriod({ start: from, end: to, step }); setResult(body.data); setExecuted(query);
      if (body.data.resultType !== "matrix") setView("table");
      location.hash = new URLSearchParams({ query, mode, start, end, step, duration }).toString();
    } catch (e) { if ((e as Error).name !== "AbortError") setError((e as Error).message); }
    finally { running.current = false; setBusy(false); }
  }

  useEffect(() => {
    if (!refresh || page !== "query") return;
    const id = setInterval(() => void run(), 30_000);
    return () => clearInterval(id);
  }, [refresh, page, query, mode, duration, start, end, step]);
  useEffect(() => () => controller.current?.abort(), []);

  useEffect(() => {
    const c = new AbortController(); setDiscoveryError(""); setDiscoveryWarning("");
    const id = setTimeout(async () => {
      try {
        const params = new URLSearchParams({ limit: "1000" });
        // Completion uses retained identities, independent of query time.
        if (metric) params.set("match[]", `{__name__=~${JSON.stringify(".*" + metric.replace(/[.*+?^${}()|[\]\\]/g, "\\$&") + ".*")}}`);
        const body = await getJSON(`/api/v1/label/__name__/values?${params}`, c.signal);
        setCatalog(body.data); setDiscoveryWarning((body.warnings || []).join(" "));
        const names = await getJSON(`/api/v1/labels?limit=1000${catalog.includes(metric) ? "&match%5B%5D=" + encodeURIComponent(metric) : ""}`, c.signal);
        setLabels(names.data.filter((x: string) => x !== "__name__"));
      } catch (e) { if ((e as Error).name !== "AbortError") setDiscoveryError((e as Error).message); }
    }, 300);
    return () => { clearTimeout(id); c.abort(); };
  }, [metric]);
  useEffect(() => {
    setValues([]); if (!label) return;
    const c = new AbortController();
    const params = new URLSearchParams({ limit: "1000" });
    if (catalog.includes(metric)) params.set("match[]", metric);
    getJSON(`/api/v1/label/${encodeURIComponent(label)}/values?${params}`, c.signal)
      .then(body => { setValues(body.data); setDiscoveryWarning((body.warnings || []).join(" ")); })
      .catch(e => { if (e.name !== "AbortError") setDiscoveryError(e.message); });
    return () => c.abort();
  }, [label, metric]);

  async function loadStatus() {
    setStatusError("");
    try { const [s, t] = await Promise.all([getJSON("/api/status"), getJSON("/api/targets")]); setStatus(s); setTargets(t); }
    catch (e) { setStatusError((e as Error).message); }
  }
  useEffect(() => { if (page === "status") void loadStatus(); }, [page]);
  const rows = result ? rowsOf(result) : [];
  const count = rows.reduce((n, row) => n + (row.values?.length || 1), 0);
  const tableRows = rows.flatMap(row => (row.values || (row.value ? [row.value] : [])).map(p => ({ metric: row.metric, point: p }))).slice(0, 1000);

  return <main>
    <header><h1>prom-lite</h1><nav><button aria-current={page === "query" ? "page" : undefined} onClick={() => setPage("query")}>Query</button><button aria-current={page === "status" ? "page" : undefined} onClick={() => setPage("status")}>Status</button></nav><span>Local metrics explorer</span></header>
    {page === "query" ? <>
      <section><label for="query">PromQL</label><textarea id="query" value={query} onInput={e => setQuery(e.currentTarget.value)} onKeyDown={e => { if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); void run(); } }} spellcheck={false}/>
        <div class="controls">
          <label>Mode<select value={mode} onChange={e => setMode(e.currentTarget.value)}><option value="range">Range</option><option value="instant">Instant</option></select></label>
          <label>Look back<select value={duration} onChange={e => { setDuration(e.currentTarget.value); setStart(""); }}><option value="300">5 minutes</option><option value="900">15 minutes</option><option value="3600">1 hour</option><option value="21600">6 hours</option><option value="86400">1 day</option></select></label>
          <label>Start (UTC)<input type="datetime-local" step="1" value={start} disabled={mode === "instant"} onInput={e => setStart(e.currentTarget.value)}/></label>
          <label>End (UTC, blank = now)<input type="datetime-local" step="1" value={end} onInput={e => setEnd(e.currentTarget.value)}/></label>
          <label>Step (seconds)<input type="number" min="0.001" step="any" value={step} disabled={mode === "instant"} onInput={e => setStep(e.currentTarget.value)}/></label>
          <button class="primary" disabled={busy} onClick={() => void run()}>{busy ? "Running…" : "Run query"}</button>
          {busy && <button onClick={() => { controller.current?.abort(); setError("Request cancelled. Server evaluation may still be running."); }}>Cancel</button>}
          <label class="check"><input type="checkbox" checked={refresh} onChange={e => setRefresh(e.currentTarget.checked)}/>Refresh every 30s</label>
        </div>
        <details><summary>Metric and label completion</summary><p>Suggestions cover retained identities, regardless of the selected time.</p><div class="controls">
          <label>Metric<input list="metrics" value={metric} onInput={e => setMetric(e.currentTarget.value)}/><datalist id="metrics">{catalog.map(x => <option value={x}/>)}</datalist></label>
          <label>Label<input list="labels" value={label} onInput={e => setLabel(e.currentTarget.value)}/><datalist id="labels">{labels.map(x => <option value={x}/>)}</datalist></label>
          <label>Value<input list="values" value={labelValue} onInput={e => setLabelValue(e.currentTarget.value)}/><datalist id="values">{values.map(x => <option value={x}/>)}</datalist></label>
          <button disabled={!catalog.includes(metric) || (!!label && !labels.includes(label))} onClick={() => setQuery(metric + (label ? `{${label}=${JSON.stringify(labelValue)}}` : ""))}>Use selector</button>
        </div>{discoveryError && <p role="alert">{discoveryError}</p>}{discoveryWarning && <p>{discoveryWarning}</p>}</details>
      </section>
      {error && <p class="error" role="alert">{error}</p>}
      {result && <section aria-label="Query results"><div class="controls"><strong>{executed}</strong><span>{result.resultType} · {rows.length} series · {count} samples</span><button disabled={result.resultType !== "matrix"} onClick={() => setView("chart")}>Chart</button><button onClick={() => setView("table")}>Table</button><button onClick={() => setView("json")}>JSON</button></div>
        {!rows.length ? <p>No data for this query and time.</p> : view === "chart" && result.resultType === "matrix" ? <>
          {rows.length > 100 && <p>Showing the first 100 of {rows.length} series. Narrow the query to see others.</p>}
          <Chart result={result} period={period} zoom={({ from, to }) => { setStart(dateInput(from.getTime() / 1000)); setEnd(dateInput(to.getTime() / 1000)); }}/>
          <p>Drag to zoom; use +/− outside the editor to zoom. Run query to load the selected range. Non-finite values appear as gaps.</p>
        </> : view === "json" ? <pre>{JSON.stringify(result, null, 2)}</pre> : <>
          {count > 1000 && <p>Showing the first 1,000 of {count} samples. JSON contains the complete response.</p>}
          <div class="scroll"><table><thead><tr><th>Labels</th><th>Time (UTC)</th><th>Value</th></tr></thead><tbody>{tableRows.map(row => <tr><td><code>{JSON.stringify(row.metric)}</code></td><td>{new Date(row.point[0] * 1000).toISOString()}</td><td>{row.point[1]}</td></tr>)}</tbody></table></div>
        </>}
      </section>}
    </> : <section><div class="controls"><h2>Collector status</h2><button onClick={() => void loadStatus()}>Refresh status</button></div>{statusError && <p role="alert">{statusError}</p>}<div class="scroll"><table><thead><tr><th>Target</th><th>Health</th><th>Last scrape (UTC)</th><th>Samples</th><th>Error</th></tr></thead><tbody>{targets.map(t => <tr><td>{t.url}</td><td>{t.up ? "UP" : "DOWN"}</td><td>{t.last_scrape_ms ? new Date(t.last_scrape_ms).toISOString() : "Pending"}</td><td>{t.samples}</td><td>{t.last_error || "—"}</td></tr>)}</tbody></table></div><h2>Storage</h2><pre>{JSON.stringify(status, null, 2)}</pre></section>}
    <footer><p>Bounded PromQL: ≤1,000 steps, 250,000 input samples; one query at a time. Narrow selectors if a query exceeds its budget. Subqueries, offset and @ are unsupported. Some range functions retain metric names; missing series can remain visible for five minutes.</p><p>Charts adapted from VictoriaMetrics VMUI (Apache-2.0). <a href="/licenses.txt">Third-party licenses</a></p></footer>
  </main>;
}
render(<App/>, document.getElementById("root")!);
