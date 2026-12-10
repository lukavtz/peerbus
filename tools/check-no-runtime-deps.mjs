#!/usr/bin/env node
// Fails when package.json declares any runtime dependency.
import { readFileSync } from "node:fs";
import { join, resolve } from "node:path";

const root = resolve(process.argv[2] ?? process.cwd());
const manifestPath = join(root, "package.json");

let manifest;
try {
  manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
} catch (error) {
  console.log(`cannot read ${manifestPath}: ${error.code ?? error.message}`);
  process.exit(2);
}

const entries = [];
for (const field of ["dependencies", "optionalDependencies"]) {
  const deps = manifest[field];
  if (deps !== null && typeof deps === "object") {
    for (const name of Object.keys(deps)) entries.push(`${field}: ${name}`);
  }
}

if (entries.length > 0) {
  for (const entry of entries.sort()) console.log(entry);
  console.log(`runtime dependencies are forbidden: ${entries.length} entry(ies)`);
  process.exit(1);
}
console.log("no runtime dependencies");
