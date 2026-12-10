import { afterAll, describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { BlobStore } from "../../src/daemon/blobs.ts";
import { BLOB_CHUNK_BYTES } from "../../src/protocol/limits.ts";

const MIB = 1024 * 1024;
/** The plan's floor for a transferred blob and its ceiling for the heap growth while streaming. */
const MIN_MIB_PER_S = 20;
const MAX_RSS_GROWTH_BYTES = 64 * MIB;

const roots: string[] = [];

afterAll(async () => {
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

async function root(): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), "peerbus-bench-blob-"));
  roots.push(dir);
  return dir;
}

/** Hashed incrementally, so measuring the stream does not first allocate the whole blob. */
function digestOf(chunk: Buffer, times: number): string {
  const hash = createHash("sha256");
  for (let i = 0; i < times; i += 1) hash.update(chunk);
  return hash.digest("hex");
}

/** One reusable chunk, so the source costs nothing but the hashing and the disk write. */
async function* repeat(chunk: Buffer, times: number): AsyncGenerator<Uint8Array> {
  for (let i = 0; i < times; i += 1) yield chunk;
}

/** A store whose limits are lifted, so a 256 MiB stream is measured instead of refused. */
function bigStore(dir: string): BlobStore {
  return new BlobStore(dir, { maxBytes: 512 * MIB, quotaPerPeer: 512 * MIB, quotaTotal: 512 * MIB });
}

describe("blob benchmark", () => {
  test("a 16 MiB blob transfers at 20 MiB/s or more", async () => {
    const dir = await root();
    const store = new BlobStore(dir);
    const size = 16 * MIB;
    const chunk = Buffer.alloc(BLOB_CHUNK_BYTES, 7);
    const sha = digestOf(chunk, size / BLOB_CHUNK_BYTES);

    const started = performance.now();
    const path = await store.receive(sha, size, repeat(chunk, size / BLOB_CHUNK_BYTES), "rea");
    const elapsedMs = performance.now() - started;
    const mibPerSecond = size / MIB / (elapsedMs / 1_000);

    expect(await Bun.file(path).size).toBe(size);
    console.log(
      `blob: 16 MiB received in ${elapsedMs.toFixed(1)} ms = ${mibPerSecond.toFixed(1)} MiB/s — threshold ${MIN_MIB_PER_S} MiB/s`,
    );
    expect(mibPerSecond).toBeGreaterThanOrEqual(MIN_MIB_PER_S);
  }, 60_000);

  test("streaming 256 MiB through receive grows RSS by less than 64 MiB", async () => {
    const dir = await root();
    const store = bigStore(dir);
    const size = 256 * MIB;
    const chunk = Buffer.alloc(BLOB_CHUNK_BYTES, 9);
    const sha = digestOf(chunk, size / BLOB_CHUNK_BYTES);

    // Warm the allocator and the hash state, then collect, so the delta is the stream itself.
    await store.receive(digestOf(chunk, 1), BLOB_CHUNK_BYTES, repeat(chunk, 1), "warm");
    Bun.gc(true);
    const before = process.memoryUsage().rss;
    const started = performance.now();
    const path = await store.receive(sha, size, repeat(chunk, size / BLOB_CHUNK_BYTES), "rea");
    const elapsedMs = performance.now() - started;
    const after = process.memoryUsage().rss;
    const growth = after - before;

    expect(await Bun.file(path).size).toBe(size);
    console.log(
      `blob: 256 MiB streamed in ${elapsedMs.toFixed(0)} ms, RSS ${(before / MIB).toFixed(1)} → ${(after / MIB).toFixed(1)} MiB (growth ${(growth / MIB).toFixed(1)} MiB) — threshold < ${MAX_RSS_GROWTH_BYTES / MIB} MiB`,
    );
    expect(growth).toBeLessThan(MAX_RSS_GROWTH_BYTES);
  }, 120_000);
});
