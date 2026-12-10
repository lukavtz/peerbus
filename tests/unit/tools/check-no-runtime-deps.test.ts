import { afterAll, expect, test } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const TOOL = join(import.meta.dir, "../../../tools/check-no-runtime-deps.mjs");
const NODE = Bun.which("node") ?? process.execPath;
const roots: string[] = [];

afterAll(() => {
  for (const root of roots) rmSync(root, { recursive: true, force: true });
});

function fixture(manifest: string): string {
  const root = mkdtempSync(join(tmpdir(), "peerbus-deps-"));
  roots.push(root);
  writeFileSync(join(root, "package.json"), manifest);
  return root;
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

test("passes when no runtime dependencies are declared", async () => {
  const root = fixture(JSON.stringify({ name: "peerbus", devDependencies: { typescript: "5.9.3" } }));
  const { code, out } = await run(root);
  expect(code).toBe(0);
  expect(out).toContain("no runtime dependencies");
});

test("passes when dependencies are empty objects", async () => {
  const root = fixture(JSON.stringify({ name: "peerbus", dependencies: {}, optionalDependencies: {} }));
  const { code, out } = await run(root);
  expect(code).toBe(0);
  expect(out).toContain("no runtime dependencies");
});

test("fails and lists every runtime dependency", async () => {
  const root = fixture(
    JSON.stringify({
      name: "peerbus",
      dependencies: { zod: "3.0.0", ws: "8.0.0" },
      optionalDependencies: { fsevents: "2.0.0" },
    }),
  );
  const { code, out } = await run(root);
  expect(code).toBe(1);
  expect(out).toContain("dependencies: ws");
  expect(out).toContain("dependencies: zod");
  expect(out).toContain("optionalDependencies: fsevents");
  expect(out).toContain("runtime dependencies are forbidden: 3 entry(ies)");
});

test("exits 2 when the manifest is not JSON", async () => {
  const root = fixture("{ not json");
  const { code, out } = await run(root);
  expect(code).toBe(2);
  expect(out).toContain("cannot read");
});

test("exits 2 when the manifest is missing", async () => {
  const { code, out } = await run(join(tmpdir(), "peerbus-missing-manifest-000000"));
  expect(code).toBe(2);
  expect(out).toContain("cannot read");
});
