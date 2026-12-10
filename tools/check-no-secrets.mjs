#!/usr/bin/env node
// Read-only repo scan for credential-shaped literals. Prints path:line: <pattern>, never the match.
import { readFileSync, readdirSync, statSync } from "node:fs";
import { join, relative, resolve } from "node:path";

const root = resolve(process.argv[2] ?? process.cwd());
const SKIP_DIRS = new Set(["node_modules", ".git", "coverage", "dist", ".metrics", "raw"]);
// Lockfiles carry base64url integrity hashes that are not credentials.
const SKIP_FILES = new Set(["bun.lock", "bun.lockb", "package-lock.json", "pnpm-lock.yaml", "yarn.lock"]);
const MAX_BYTES = 2 * 1024 * 1024;
const SNIFF_BYTES = 8192;
const FIXTURE_DIR = "tests/fixtures/";

// Character classes keep the scanner from flagging its own pattern literals.
const PATTERNS = [
  ["tailscale-key", /tskey[-]/],
  ["github-token", /gh[p]_/],
  ["github-token", /gh[o]_/],
  ["github-token", /github[_]pat_/],
  ["private-key-block", /[-]{5}BEGIN/],
];

const BASE64URL_RUN = /[A-Za-z0-9_-]{43,}/g;
// Content addressing is a core primitive here: lowercase hex digests and single-character
// sentinels are ids and padding, not credentials. Everything else that long is token-shaped.
const HEX_DIGEST = /^[0-9a-f]+$/;
const REPEATED_CHAR = /^(.)\1*$/;

function hasTokenRun(line) {
  for (const [run] of line.matchAll(BASE64URL_RUN)) {
    if (!HEX_DIGEST.test(run) && !REPEATED_CHAR.test(run)) return true;
  }
  return false;
}

const findings = [];
try {
  const queue = [root];
  while (queue.length > 0) {
    const dir = queue.pop();
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const path = join(dir, entry.name);
      const rel = relative(root, path).replace(/\\/g, "/");
      if (entry.isDirectory()) {
        if (!SKIP_DIRS.has(entry.name)) queue.push(path);
        continue;
      }
      if (!entry.isFile() || SKIP_FILES.has(rel) || statSync(path).size > MAX_BYTES) continue;
      const bytes = readFileSync(path);
      if (bytes.subarray(0, SNIFF_BYTES).includes(0)) continue;
      const inFixtures = rel.startsWith(FIXTURE_DIR);
      bytes
        .toString("utf8")
        .split("\n")
        .forEach((line, index) => {
          for (const [name, pattern] of PATTERNS) {
            if (pattern.test(line)) findings.push(`${rel}:${index + 1}: ${name}`);
          }
          if (!inFixtures && hasTokenRun(line)) findings.push(`${rel}:${index + 1}: base64url-secret`);
        });
    }
  }
} catch (error) {
  console.log(`cannot scan ${root}: ${error.code ?? error.message}`);
  process.exit(2);
}

if (findings.length > 0) {
  for (const finding of findings.sort()) console.log(finding);
  console.log(`secret scan failed: ${findings.length} finding(s)`);
  process.exit(1);
}
console.log("secret scan ok");
