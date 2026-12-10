import { afterEach, describe, expect, test } from "bun:test";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { BlobStore } from "../../src/daemon/blobs.ts";
import { saveConfig } from "../../src/daemon/config.ts";
import { startDaemon, type DaemonHandle } from "../../src/daemon/main.ts";
import type { Envelope } from "../../src/protocol/envelope.ts";
import { encodeFrame } from "../../src/protocol/frame.ts";
import { MAX_TEXT_BYTES, SPOOL_COMPACT_BYTES } from "../../src/protocol/limits.ts";
import { startCluster, type Cluster } from "./helpers/nodes.ts";

let cluster: Cluster | undefined;
const localRoots: string[] = [];
const localDaemons: DaemonHandle[] = [];

afterEach(async () => {
  await cluster?.cleanup();
  cluster = undefined;
  for (const handle of localDaemons.splice(0)) await handle.stop().catch(() => {});
  for (const root of localRoots.splice(0)) await rm(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 20 }).catch(() => {});
});

function ids(items: readonly Envelope[]): string[] {
  return items.map((item) => item.id);
}

describe("a daemon that restarts over the same root", () => {
  test("keeps every undelivered envelope and the same scanned count", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const first = randomUUID();
    const second = randomUUID();
    expect(await a.send("b", { id: first, text: "before the restart" })).toEqual({ outcome: "delivered" });
    expect(await a.send("b", { id: second, text: "also before" })).toEqual({ outcome: "delivered" });

    const before = await cluster.drain(b);
    expect(before.scanned).toBe(2);
    expect(ids(before.items)).toEqual([first, second]);

    const restarted = await cluster.restart(b);
    expect(restarted.root).toBe(b.root);
    expect(restarted.config.self.listen.port).toBe(cluster.port("b"));

    const after = await cluster.drain(restarted);
    expect(after.scanned).toBe(2);
    expect(after.truncated).toBe(false);
    expect(ids(after.items)).toEqual([first, second]);
    expect(after.items[0]).toMatchObject({ id: first, from: "a", to: "b", text: "before the restart" });
  });

  test("still answers a replayed frame as a duplicate and spools it once", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const env: Envelope = { id: randomUUID(), kind: "say", from: "a", to: "b", agent: "main", hop: 0, text: "replay me" };
    const bytes = encodeFrame(env, a.key("b"));

    const before = await cluster.raw("b", "a");
    before.write(bytes);
    expect((await before.until("ack")).dup).toBeUndefined();

    const restarted = await cluster.restart(b);

    const after = await cluster.raw("b", "a");
    after.write(bytes);
    const ack = await after.until("ack");
    expect(ack).toMatchObject({ kind: "ack", from: "b", to: "a", replyTo: env.id, dup: true });

    const { items, scanned } = await cluster.drain(restarted);
    expect(scanned).toBe(1);
    expect(ids(items)).toEqual([env.id]);
  });

  test("keeps the undelivered envelopes across a restart after compaction", async () => {
    cluster = await startCluster();
    const b = cluster.node("b");
    const heavy = "x".repeat(MAX_TEXT_BYTES);
    const kept = [randomUUID(), randomUUID()];
    await b.spool.append({ id: kept[0]!, kind: "inbox", from: "a", to: "b", hop: 0, text: "kept one" }, cluster.now());
    await b.spool.append({ id: kept[1]!, kind: "inbox", from: "a", to: "b", hop: 0, text: "kept two" }, cluster.now());

    // A fixed count, not a size poll: nothing may stat the journal while `compact()` may be
    // rewriting it, so the fill is sized up front. The filler ids are never asserted.
    // This fill costs two fsyncs per append, which is why the test carries an explicit timeout:
    // under the 5 s default a loaded runner times out mid-fill, and the `ENOENT` that surfaced in
    // CI came from the aborted loop stat-ing a root that cleanup had already removed. It goes away
    // with a small `compactBytes`.
    const filler = Math.ceil(SPOOL_COMPACT_BYTES / MAX_TEXT_BYTES) + 1;
    for (let i = 0; i < filler; i++) {
      await b.spool.append({ id: randomUUID(), kind: "inbox", from: "a", to: "b", hop: 0, text: heavy }, cluster.now());
    }

    expect(await b.spool.compact(cluster.now())).toBe(true);
    // Read only after compaction has resolved: every entry here is undelivered, so the rewrite
    // keeps them all and the journal is back in place, non-empty.
    expect((await stat(join(b.root, "spool", "inbox.jsonl"))).size).toBeGreaterThan(0);
    const compacted = await cluster.drain(b);
    expect(compacted.truncated).toBe(false);
    expect(ids(compacted.items).slice(0, 2)).toEqual(kept);

    const restarted = await cluster.restart(b);
    const after = await cluster.drain(restarted);
    expect(after.scanned).toBe(compacted.scanned);
    expect(ids(after.items)).toEqual(ids(compacted.items));
    expect(ids(after.items)).toContain(kept[0]!);
    expect(ids(after.items)).toContain(kept[1]!);
  }, 60_000);

  test("reclaims blob space at startup, dropping the least recently used unpinned blob", async () => {
    // A quota small enough to evict: the cluster boots the real 4 GiB store, where gc removes nothing.
    const size = 4096;
    const quotaTotal = 2 * size;
    const root = await mkdtemp(join(tmpdir(), "peerbus-gc-"));
    localRoots.push(root);
    await mkdir(join(root, "keys"), { recursive: true, mode: 0o700 });
    await saveConfig(join(root, "config.json"), {
      self: { id: "solo", listen: { mode: "loopback", port: 1 } },
      peers: {},
      daemon: { script: null },
    });
    const logs: string[] = [];

    const digests: string[] = [];
    const seeded = new BlobStore(root, { quotaTotal });
    for (let i = 0; i < 3; i++) {
      const path = join(root, `staged-${i}`);
      await writeFile(path, randomBytes(size));
      digests.push((await seeded.putFile(path)).sha256);
    }

    // The daemon collects once right after startup, over whatever the previous run left on disk.
    const handle = await startDaemon({
      exec: async () => {
        throw new Error("loopback mode must not call tailscale");
      },
      tailnetWaitMs: 0,
      gcIntervalMs: 600_000,
      resolvePaths: () => ({ root, config: join(root, "config.json"), keys: join(root, "keys") }),
      nowMs: () => Date.now(),
      log: (level, message) => void logs.push(`${level}: ${message}`),
      platform: process.platform,
      username: "test",
      pid: process.pid,
      scheduler: { setTimeout: () => ({ cancel: () => {} }) },
      idleExitMs: 60_000,
      createBlobStore: (dir) => new BlobStore(dir, { quotaTotal }),
      // No listener: the reclaim happens at startup, before any peer can connect.
      startServer: async () => ({ port: 1, address: "127.0.0.1", connections: () => 0, close: async () => {} }),
    });
    localDaemons.push(handle);

    const store = new BlobStore(root, { quotaTotal });
    const survivors: string[] = [];
    for (const digest of digests) if (await store.has(digest)) survivors.push(digest);
    expect(survivors).toHaveLength(2);
    expect(logs).toContain("info: blob gc removed 1 blob(s)");

    // Pins live in memory, so the survivor is pinned again; a fresh blob pushes the store over quota.
    const pinned = survivors[0]!;
    const unpinned = survivors[1]!;
    store.pin(pinned, "envelope-1");
    const path = join(root, "staged-extra");
    await writeFile(path, randomBytes(size));
    const extra = (await store.putFile(path)).sha256;

    expect(await store.gc(Date.now())).toBe(1);
    expect(await store.has(pinned)).toBe(true);
    expect(await store.has(extra)).toBe(true);
    expect(await store.has(unpinned)).toBe(false);
    // The index is only a cache: what must survive is the file itself.
    expect(await Bun.file(store.pathFor(pinned)).exists()).toBe(true);
    expect(await Bun.file(store.pathFor(unpinned)).exists()).toBe(false);
  });
});
