import { afterAll, expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const TOOL = join(import.meta.dir, "../../../tools/check-coverage.mjs");
const NODE = Bun.which("node") ?? process.execPath;
const roots: string[] = [];

afterAll(() => {
  for (const root of roots) rmSync(root, { recursive: true, force: true });
});

function fixture(srcFiles: string[], records: string[]): string {
  const root = mkdtempSync(join(tmpdir(), "peerbus-coverage-"));
  roots.push(root);
  for (const file of srcFiles) {
    mkdirSync(join(root, "src", ...file.split("/").slice(0, -1)), { recursive: true });
    writeFileSync(join(root, "src", ...file.split("/")), "export const x = 1;\n");
  }
  if (records.length > 0) {
    mkdirSync(join(root, "coverage"), { recursive: true });
    writeFileSync(join(root, "coverage", "lcov.info"), records.join(""));
  }
  return root;
}

// Mirrors what bun 1.4.4 emits: no BRF/BRH unless the caller adds them.
function record(sf: string, hit: number, total: number, branches?: [number, number]): string {
  const branchLines = branches === undefined ? "" : `BRF:${branches[0]}\nBRH:${branches[1]}\n`;
  return `TN:\nSF:${sf}\nLF:${total}\nLH:${hit}\nFNF:${total}\nFNH:${hit}\n${branchLines}end_of_record\n`;
}

async function run(root: string): Promise<{ code: number; out: string }> {
  const proc = Bun.spawn([NODE, TOOL, root], { stdout: "pipe", stderr: "pipe" });
  const [out, err, code] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  return { code, out: out + err };
}

const BRANCH_NOTE = "note: branch counters are not emitted by bun 1.4.4 lcov";

test("passes when every src file is at 100% lines and functions", async () => {
  const root = fixture(
    ["a.ts", "protocol/frame.ts"],
    [record("src/a.ts", 10, 10), record("src/protocol/frame.ts", 4, 4)],
  );
  const { code, out } = await run(root);
  expect(code).toBe(0);
  expect(out).toContain("coverage gate ok: 2 src file(s) at 100%");
  expect(out).toContain(BRANCH_NOTE);
});

test("fails and names the file when a line is missed", async () => {
  const root = fixture(["a.ts"], [record("src/a.ts", 9, 10)]);
  const { code, out } = await run(root);
  expect(code).toBe(1);
  expect(out).toContain("src/a.ts: lines 90.0% functions 90.0% branches n/a");
  expect(out).toContain("coverage gate failed: 1 of 1 src file(s) below 100%");
});

test("fails when a function is missed", async () => {
  const partial = "TN:\nSF:src/a.ts\nLF:10\nLH:10\nFNF:2\nFNH:1\nend_of_record\n";
  const root = fixture(["a.ts"], [partial]);
  const { code, out } = await run(root);
  expect(code).toBe(1);
  expect(out).toContain("src/a.ts: lines 100.0% functions 50.0% branches n/a");
});

test("fails when branch counters are present and a branch is missed", async () => {
  const root = fixture(["a.ts"], [record("src/a.ts", 10, 10, [4, 3])]);
  const { code, out } = await run(root);
  expect(code).toBe(1);
  expect(out).toContain("src/a.ts: lines 100.0% functions 100.0% branches 75.0%");
  expect(out).not.toContain(BRANCH_NOTE);
});

test("passes when branch counters are present and fully hit", async () => {
  const root = fixture(["a.ts"], [record("src/a.ts", 10, 10, [4, 4])]);
  const { code, out } = await run(root);
  expect(code).toBe(0);
  expect(out).toContain("coverage gate ok: 1 src file(s) at 100%");
  expect(out).not.toContain(BRANCH_NOTE);
});

test("fails when a src file is absent from lcov", async () => {
  const root = fixture(["a.ts", "b.ts"], [record("src/a.ts", 10, 10)]);
  const { code, out } = await run(root);
  expect(code).toBe(1);
  expect(out).toContain("src/b.ts: lines 0.0% functions 0.0% branches n/a (absent from lcov)");
  expect(out).not.toContain("src/a.ts:");
});

test("fails when lcov.info is missing", async () => {
  const root = fixture(["a.ts"], []);
  const { code, out } = await run(root);
  expect(code).toBe(1);
  expect(out).toContain("run: bun test --coverage --coverage-reporter=lcov");
});

test("ignores non-src records with uncovered lines", async () => {
  const root = fixture(
    ["a.ts"],
    [
      record("src/a.ts", 10, 10),
      record("C:\\Users\\rinat\\.omp\\agent\\cache\\touch-hook\\abc\\_omp_preload.cjs", 4, 5),
      record("tests/unit/a.test.ts", 1, 9),
    ],
  );
  const { code, out } = await run(root);
  expect(code).toBe(0);
  expect(out).toContain("coverage gate ok: 1 src file(s) at 100%");
});

test("matches absolute Windows-style lcov paths", async () => {
  const root = fixture(["protocol/frame.ts"], [record("D:\\work\\peerbus\\src\\protocol\\frame.ts", 7, 7)]);
  const { code, out } = await run(root);
  expect(code).toBe(0);
  expect(out).toContain("coverage gate ok: 1 src file(s) at 100%");
});
