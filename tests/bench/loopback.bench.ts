import { afterAll, describe, expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { BlobStore } from "../../src/daemon/blobs.ts";
import { parseConfig, type Config } from "../../src/daemon/config.ts";
import { Dedup } from "../../src/daemon/dedup.ts";
import { createOutbound, type Outbound } from "../../src/daemon/outbound.ts";
import { startServer, type RunningServer } from "../../src/daemon/server.ts";
import { Spool } from "../../src/daemon/spool.ts";
import type { Envelope } from "../../src/protocol/envelope.ts";

const SECRET = Buffer.alloc(32, 7);
const WARMUP = 20;
const SAMPLES = 200;
/** The plan's ceiling for the 95th percentile of a loopback `say` round trip. */
const MAX_P95_MS = 250;

interface Node {
  readonly config: Config;
  readonly server: RunningServer;
  readonly spool: Spool;
  readonly blobs: BlobStore;
  readonly root: string;
}

const roots: string[] = [];
const closers: Array<() => Promise<void>> = [];

afterAll(async () => {
  for (const close of closers.reverse()) await close();
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

async function node(selfId: string, peerId: string): Promise<Node> {
  const root = await mkdtemp(join(tmpdir(), `peerbus-bench-${selfId}-`));
  roots.push(root);
  const dedup = new Dedup(root);
  await dedup.load(0);
  const spool = new Spool(root, dedup);
  const blobs = new BlobStore(root);
  const config = parseConfig(
    JSON.stringify({
      self: { id: selfId, listen: { mode: "loopback", port: 1 } },
      peers: { [peerId]: { host: "127.0.0.1", port: 1, node: `${peerId}.example`, ask: "allow" } },
      daemon: { script: null },
    }),
  );
  config.self.listen.port = 0; // parseConfig rejects port 0, so the ephemeral port is set afterwards
  const server = await startServer({
    config,
    secrets: new Map([[peerId, SECRET]]),
    spool,
    blobs,
    nowMs: () => Date.now(),
    log: () => {},
    onAsk: async () => {},
  });
  closers.push(() => server.close());
  return { config, server, spool, blobs, root };
}

function say(from: string, to: string, index: number): Envelope {
  return {
    id: randomUUID(),
    kind: "say",
    from,
    to,
    agent: "main",
    hop: 0,
    text: `bench ${index}`.padEnd(600, "x"),
  };
}

function percentile(sorted: readonly number[], p: number): number {
  return sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)]!;
}

describe("loopback benchmark", () => {
  test("p95 of a say round trip between two loopback nodes is under 250 ms", async () => {
    const a = await node("luxvtz", "rea");
    const b = await node("rea", "luxvtz");
    const outbound: Outbound = createOutbound({
      config: { ...a.config, peers: { rea: { host: "127.0.0.1", port: b.server.port, node: "rea.example", ask: "allow" } } },
      secrets: new Map([["rea", SECRET]]),
      blobs: a.blobs,
      nowMs: () => Date.now(),
      log: () => {},
      sleep: (ms) => new Promise<void>((resolve) => setTimeout(resolve, ms)),
    });
    closers.push(() => outbound.close());

    const measure = async (index: number): Promise<number> => {
      const env = say("luxvtz", "rea", index);
      const started = performance.now();
      const answer = await outbound.send("rea", env, 10_000);
      const elapsed = performance.now() - started;
      if (answer.outcome !== "delivered") throw new Error(`outcome was ${answer.outcome}`);
      return elapsed;
    };

    for (let i = 0; i < WARMUP; i += 1) await measure(i);
    const samples: number[] = [];
    for (let i = 0; i < SAMPLES; i += 1) samples.push(await measure(WARMUP + i));
    samples.sort((x, y) => x - y);
    const p50 = percentile(samples, 50);
    const p95 = percentile(samples, 95);
    const p99 = percentile(samples, 99);

    // The link is reused: one connection carries every sample.
    expect(b.server.connections()).toBe(1);
    expect(await b.spool.undelivered(SAMPLES + WARMUP)).toMatchObject({ scanned: SAMPLES + WARMUP, truncated: false });
    console.log(
      `loopback say (connect-reuse, ack received): p50 ${p50.toFixed(2)} ms, p95 ${p95.toFixed(2)} ms, p99 ${p99.toFixed(2)} ms over ${SAMPLES} samples — threshold p95 < ${MAX_P95_MS} ms`,
    );
    expect(p95).toBeLessThan(MAX_P95_MS);
  }, 60_000);
});
