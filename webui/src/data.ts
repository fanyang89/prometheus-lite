export type Point = [number, string];
export type Row = { metric: Record<string, string>; value?: Point; values?: Point[] };
export type Result = { resultType: "vector" | "matrix" | "scalar" | "string"; result: Row[] | Point };

export function rowsOf(data: Result): Row[] {
  return data.resultType === "scalar" || data.resultType === "string"
    ? [{ metric: {}, value: data.result as Point }] : data.result as Row[];
}

// Preserve timestamp alignment across sparse series; never join missing samples.
export function align(rows: Row[]): [number[], ...(number | null)[][]] {
  const times = [...new Set(rows.flatMap(row => (row.values || []).map(p => p[0])))].sort((a, b) => a - b);
  return [times, ...rows.map(row => {
    const points = new Map((row.values || []).map(([t, v]) => [t, Number(v)]));
    return times.map(t => { const v = points.get(t); return v !== undefined && Number.isFinite(v) ? v : null; });
  })];
}

export async function getJSON(path: string, signal?: AbortSignal) {
  const response = await fetch(path, { signal });
  const body = await response.json();
  if (!response.ok || body.status === "error") throw new Error(body.error || `HTTP ${response.status}`);
  return body;
}
