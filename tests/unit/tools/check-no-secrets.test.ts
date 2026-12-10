import { afterAll, expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const TOOL = join(import.meta.dir, "../../../tools/check-no-secrets.mjs");
const NODE = Bun.which("node") ?? process.execPath;
const roots: string[] = [];

afterAll(() => {
  for (const root of roots) rmSync(root, { recursive: true, force: true });
});

function fixture(files: Record<string, string | Uint8Array>): string {
  const root = mkdtempSync(join(tmpdir(), "peerbus-secrets-"));
  roots.push(root);
  for (const [rel, content] of Object.entries(files)) {
    mkdirSync(join(root, ...rel.split("/").slice(0, -1)), { recursive: true });
    writeFileSync(join(root, ...rel.split("/")), content);
  }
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

test("passes on a clean repo", async () => {
  const root = fixture({ "src/a.ts": "export const a = 1;\n", "README.md": "hello\n" });
  const { code, out } = await run(root);
  expect(code).toBe(0);
  expect(out).toContain("secret scan ok");
});

test("fails on a tailscale key without printing it", async () => {
  const secret = ["tskey", "-auth-", "ABCDEFGHIJKLMNOPQRSTUVWXYZ012345"].join("");
  const root = fixture({ "src/a.ts": `const key = "${secret}";\n` });
  const { code, out } = await run(root);
  expect(code).toBe(1);
  expect(out).toContain("src/a.ts:1: tailscale-key");
  expect(out).not.toContain(secret);
  expect(out).not.toContain("ABCDEFGHIJKLMNOPQRSTUVWXYZ012345");
});

test("fails on a 43-character mixed-case base64url token outside fixtures", async () => {
  const token = `A${"b".repeat(20)}C${"d".repeat(21)}`;
  const root = fixture({ "src/a.ts": `const k = "${token}";\n` });
  const { code, out } = await run(root);
  expect(code).toBe(1);
  expect(out).toContain("src/a.ts:1: base64url-secret");
  expect(out).not.toContain(token);
});

test("allows a 43-character token run inside tests/fixtures", async () => {
  const root = fixture({ "tests/fixtures/key.txt": `A${"b".repeat(20)}C${"d".repeat(21)}\n` });
  const { code, out } = await run(root);
  expect(code).toBe(0);
  expect(out).toContain("secret scan ok");
});

test("allows a 64-character lowercase hex digest", async () => {
  const digest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
  const root = fixture({ "src/a.ts": `const sha = "${digest}";\n` });
  const { code, out } = await run(root);
  expect(code).toBe(0);
  expect(out).toContain("secret scan ok");
});

test("allows a 43-character run of one repeated character", async () => {
  const root = fixture({ "src/a.ts": `const NONE = "${"0".repeat(43)}";\n` });
  const { code, out } = await run(root);
  expect(code).toBe(0);
  expect(out).toContain("secret scan ok");
});

test("fails on a hex digest with base64url-only separators", async () => {
  const token = `${"a".repeat(42)}_`;
  const root = fixture({ "src/a.ts": `const k = "${token}";\n` });
  const { code, out } = await run(root);
  expect(code).toBe(1);
  expect(out).toContain("src/a.ts:1: base64url-secret");
});

test("skips files with a NUL byte in the first 8192 bytes", async () => {
  const root = fixture({ "bin/blob.dat": new Uint8Array([0x74, 0x73, 0x6b, 0x65, 0x79, 0x2d, 0x00, 0x41]) });
  const { code, out } = await run(root);
  expect(code).toBe(0);
  expect(out).toContain("secret scan ok");
});

test("skips node_modules, coverage and lockfiles", async () => {
  const skipped = ["tskey", "-auth-ABCDEFGHIJKLMNOP\n"].join("");
  const root = fixture({
    "node_modules/pkg/index.js": skipped,
    "coverage/lcov.info": skipped,
    "bun.lock": `sha512-${"a".repeat(64)}\n`,
  });
  const { code, out } = await run(root);
  expect(code).toBe(0);
  expect(out).toContain("secret scan ok");
});

test("reports github and private-key patterns", async () => {
  const root = fixture({
    "a.txt": `token ${["gh", "p_", "abcdefghijklmnopqrstuvwxyz0123456789"].join("")}\n`,
    "b.txt": `${"-".repeat(5)}BEGIN RSA PRIVATE KEY${"-".repeat(5)}\n`,
  });
  const { code, out } = await run(root);
  expect(code).toBe(1);
  expect(out).toContain("a.txt:1: github-token");
  expect(out).toContain("b.txt:1: private-key-block");
});

test("exits 2 when the root is unreadable", async () => {
  const { code, out } = await run(join(tmpdir(), "peerbus-missing-root-000000"));
  expect(code).toBe(2);
  expect(out).toContain("cannot scan");
});
