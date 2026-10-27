import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const lock = JSON.parse(readFileSync("package-lock.json", "utf8"));
const sections = ["prom-lite Web UI\nCharts derived from VictoriaMetrics VMUI\nCopyright VictoriaMetrics contributors\nUpstream: 3d0bb00cb7c03d5cf12272ed34d2c59198ca4f73\nSee webui/README.md for local modifications.\n\n" + readFileSync("VMUI-LICENSE", "utf8")];
for (const [path, pkg] of Object.entries(lock.packages).sort()) {
  if (!path || pkg.dev) continue;
  const files = readdirSync(path).filter(name => /^(license|licence|copying|notice)(\.|$)/i.test(name));
  if (!files.length) throw new Error(`Missing license text for ${path}`);
  sections.push(`${path} ${pkg.version}\n\n` + files.sort().map(name => readFileSync(join(path, name), "utf8")).join("\n"));
}
writeFileSync("dist/licenses.txt", sections.join("\n\n========================================\n\n"));
