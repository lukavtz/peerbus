#!/usr/bin/env node
// Fails unless every file under src/ is at 100% lines and functions in coverage/lcov.info,
// and at 100% branches whenever the reporter emits branch counters.
import { readFileSync, readdirSync } from "node:fs";
import { join, resolve } from "node:path";

const root = resolve(process.argv[2] ?? process.cwd());
const lcovPath = join(root, "coverage", "lcov.info");
const srcDir = join(root, "src");

let lcov;
try {
  lcov = readFileSync(lcovPath, "utf8");
} catch {
  console.log(`missing ${lcovPath}; run: bun test --coverage --coverage-reporter=lcov`);
  process.exit(1);
}

function walk(dir, out) {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) walk(path, out);
    else if (entry.isFile()) out.push(path);
  }
  return out;
}

let files;
try {
  files = walk(srcDir, []).map((path) => path.slice(srcDir.length + 1).replace(/\\/g, "/"));
} catch {
  console.log(`missing ${srcDir}; nothing to gate`);
  process.exit(1);
}

const FIELDS = new Set(["LF", "LH", "FNF", "FNH", "BRF", "BRH"]);
// A record under these directories can never be ours, however its path ends.
const FOREIGN = new Set(["node_modules", "coverage", "dist", ".git"]);
const records = [];
let current = null;
for (const raw of lcov.split("\n")) {
  const line = raw.trim();
  if (line.startsWith("SF:")) {
    const segments = line
      .slice(3)
      .replace(/\\/g, "/")
      .split("/")
      .filter((s) => s.length > 0 && s !== ".");
    current = { segments, metrics: {} };
  } else if (line === "end_of_record") {
    if (current !== null) records.push(current);
    current = null;
  } else if (current !== null) {
    const colon = line.indexOf(":");
    const field = colon === -1 ? "" : line.slice(0, colon);
    if (FIELDS.has(field)) current.metrics[field] = Number(line.slice(colon + 1)) || 0;
  }
}

// lcov paths may be absolute or relative with either separator; match on the trailing src/<key> segments.
// A record without line and function counters says nothing about the file, so it counts as absent.
function metricsFor(key) {
  const wanted = ["src", ...key.split("/")];
  for (const record of records) {
    const offset = record.segments.length - wanted.length;
    const tail = offset >= 0 ? record.segments.slice(offset) : [];
    const counters = record.metrics;
    if (
      tail.length === wanted.length &&
      wanted.every((segment, i) => tail[i] === segment) &&
      !record.segments.some((segment) => FOREIGN.has(segment)) &&
      counters.LF !== undefined &&
      counters.LH !== undefined &&
      counters.FNF !== undefined &&
      counters.FNH !== undefined
    ) {
      return counters;
    }
  }
  return undefined;
}

const ZERO = { LF: 1, LH: 0, FNF: 1, FNH: 0 };
const ratio = (hit, total) => (total === undefined || total === 0 ? "n/a" : `${((hit / total) * 100).toFixed(1)}%`);
const offenders = [];
let branchless = 0;
for (const key of files.sort()) {
  const found = metricsFor(key);
  const m = found ?? ZERO;
  const hasBranches = found !== undefined && (m.BRF !== undefined || m.BRH !== undefined);
  if (found !== undefined && !hasBranches) branchless++;
  const branchesMissed = hasBranches && m.BRF !== m.BRH;
  if (found === undefined || m.LF !== m.LH || m.FNF !== m.FNH || branchesMissed) {
    const suffix = found === undefined ? " (absent from lcov)" : "";
    const branches = hasBranches ? ratio(m.BRH, m.BRF) : "n/a";
    offenders.push(
      `src/${key}: lines ${ratio(m.LH, m.LF)} functions ${ratio(m.FNH, m.FNF)} branches ${branches}${suffix}`,
    );
  }
}

if (offenders.length > 0) {
  for (const line of offenders) console.log(line);
  console.log(`coverage gate failed: ${offenders.length} of ${files.length} src file(s) below 100%`);
} else {
  console.log(`coverage gate ok: ${files.length} src file(s) at 100%`);
}
if (branchless > 0) {
  console.log(
    "note: branch counters are not emitted by bun 1.4.4 lcov; branch coverage is asserted by review, not by this gate",
  );
}
process.exit(offenders.length > 0 ? 1 : 0);
