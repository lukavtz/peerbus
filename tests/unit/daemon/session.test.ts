import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { BlobStore } from "../../../src/daemon/blobs.ts";
import type { Config } from "../../../src/daemon/config.ts";
import { Dedup } from "../../../src/daemon/dedup.ts";
import { createSessionState, prune, routeEnvelope, type BlobRef, type SessionOptions } from "../../../src/daemon/session.ts";
import { Spool } from "../../../src/daemon/spool.ts";
import type { Envelope } from "../../../src/protocol/envelope.ts";
import { PeerBusError } from "../../../src/protocol/errors.ts";
import { ASK_BUDGET_PER_HOUR, MAX_BLOB_FETCHES_PER_MIN } from "../../../src/protocol/limits.ts";

const SELF = "luxvtz";
const PEER = "rea";
const THIRD = "bob";

const config: Config = {
  self: { id: SELF, listen: { mode: "loopback", port: 1 } },
  peers: {
    [PEER]: { host: "127.0.0.1", port: 2, node: "rea.example", ask: "allow" },
    [THIRD]: { host: "127.0.0.1", port: 3, node: "bob.example", ask: "allow" },
  },
  daemon: { script: null },
};

let root = "";
let spool!: Spool;
let blobs!: BlobStore;
let clock = { now: 1_000 };
const logs: string[] = [];

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), "peerbus-session-"));
  const dedup = new Dedup(root);
  await dedup.load(0);
  spool = new Spool(root, dedup);
  blobs = new BlobStore(root);
  clock = { now: 1_000 };
  logs.length = 0;
});

afterEach(async () => {
  await rm(root, { recursive: true, force: true });
});

interface Sent {
  env: Envelope;
  raw: Buffer[];
}

class FakeLink {
  peerId = PEER;
  readonly sent: Sent[] = [];
  /** The reply being sent right now, so a handler may answer before it resolves. */
  current: Sent | undefined;

  send(env: Envelope): Promise<void> {
    const entry: Sent = { env, raw: [] };
    this.sent.push(entry);
    this.current = entry;
    return Promise.resolve();
  }

  sendRaw(bytes: Buffer): Promise<void> {
    this.current!.raw.push(Buffer.from(bytes));
    return Promise.resolve();
  }

  async until(kind: Envelope["kind"]): Promise<Sent> {
    const deadline = Date.now() + 2_000;
    for (;;) {
      const hit = this.sent.find((entry) => entry.env.kind === kind);
      if (hit !== undefined) return hit;
      if (Date.now() > deadline) throw new Error(`no ${kind} was sent`);
      await Bun.sleep(1);
    }
  }

  last(): Sent {
    return this.sent[this.sent.length - 1]!;
  }
}

function options(over: Partial<SessionOptions> = {}): SessionOptions {
  return {
    config,
    spool,
    blobs,
    state: createSessionState(),
    link: new FakeLink(),
    nowMs: () => clock.now,
    log: (_level, message) => void logs.push(message),
    onAsk: async () => {},
    ...over,
  };
}

function say(id: string = randomUUID(), extra: Partial<Envelope> = {}): Envelope {
  return { id, kind: "say", from: PEER, to: SELF, agent: "main", text: `hi ${id}`, hop: 0, ...extra };
}

function inbox(id: string = randomUUID(), extra: Partial<Envelope> = {}): Envelope {
  return { id, kind: "inbox", from: PEER, to: SELF, text: `note ${id}`, hop: 0, ...extra };
}

function askEnv(id: string = randomUUID()): Envelope {
  return {
    id,
    kind: "ask",
    from: PEER,
    to: SELF,
    agent: "main",
    text: "how many?",
    hop: 0,
    ask: { maxTokens: 100, maxContextBytes: 1_000, timeoutMs: 5_000 },
  };
}

function blobOf(bytes: Buffer): BlobRef {
  return { sha256: createHash("sha256").update(bytes).digest("hex"), size: bytes.byteLength, name: "note.bin" };
}

async function storedBlob(bytes: Buffer): Promise<BlobRef> {
  const file = join(root, `src-${randomUUID()}.bin`);
  await writeFile(file, bytes);
  return { ...(await blobs.putFile(file)), name: "note.bin" };
}

describe("session say and inbox", () => {
  test("a fresh say is spooled, acked and handed on once", async () => {
    const stored: Envelope[] = [];
    const link = new FakeLink();
    const opts = options({ link, onStored: (env) => void stored.push(env) });
    const env = say("m1");
    await routeEnvelope(opts, env);
    expect(link.sent).toHaveLength(1);
    expect(link.sent[0]!.env).toMatchObject({ kind: "ack", from: SELF, to: PEER, replyTo: "m1", hop: 0 });
    expect(link.sent[0]!.env.dup).toBeUndefined();
    expect(await spool.find("m1")).toEqual(env);
    expect(stored).toEqual([env]);
  });

  test("a repeated envelope is acked as duplicate and not handed on again", async () => {
    const stored: Envelope[] = [];
    const link = new FakeLink();
    const opts = options({ link, onStored: (env) => void stored.push(env) });
    await routeEnvelope(opts, inbox("m2"));
    await routeEnvelope(opts, inbox("m2"));
    expect(link.sent[1]!.env).toMatchObject({ kind: "ack", replyTo: "m2", dup: true });
    expect(stored).toHaveLength(1);
    expect((await spool.undelivered(10)).items).toHaveLength(1);
  });

  test("a full spool is answered with error spool_full and nothing is stored", async () => {
    const spooled = new Spool(root, new Dedup(root), { maxUndelivered: 0 });
    const stored: Envelope[] = [];
    const link = new FakeLink();
    await routeEnvelope(options({ link, spool: spooled, onStored: (env) => void stored.push(env) }), say("m3"));
    expect(link.sent[0]!.env).toMatchObject({
      kind: "error",
      replyTo: "m3",
      error: { code: "spool_full", message: "spool_full" },
    });
    expect(stored).toEqual([]);
    expect(await spooled.find("m3")).toBeUndefined();
  });

  test("a spool failure other than spool_full fails the link", async () => {
    class BrokenSpool extends Spool {
      override append(): Promise<{ duplicate: boolean }> {
        return Promise.reject(new PeerBusError("internal", "disk"));
      }
    }
    const broken = new BrokenSpool(root, new Dedup(root));
    const link = new FakeLink();
    await expect(routeEnvelope(options({ link, spool: broken }), say("m4"))).rejects.toMatchObject({ code: "internal" });
    expect(link.sent).toEqual([]);
  });

  test("a missing blob is fetched from the sender and a failure is logged by code", async () => {
    const blob = blobOf(Buffer.from("payload"));
    const asked: Array<[string, string, BlobRef]> = [];
    const link = new FakeLink();
    const opts = options({
      link,
      fetchBlob: (peerId, id, ref) => {
        asked.push([peerId, id, ref]);
        return Promise.reject(new PeerBusError("blob_unauthorized", "no"));
      },
    });
    await routeEnvelope(opts, say("m5", { blob }));
    await routeEnvelope(opts, say("m6"));
    expect(asked).toEqual([[PEER, "m5", blob]]);
    expect(logs).toEqual([`${PEER}: blob fetch failed: blob_unauthorized`]);
  });

  test("a blob already in the store is not fetched", async () => {
    const blob = await storedBlob(Buffer.from("already here"));
    let fetches = 0;
    await routeEnvelope(
      options({
        fetchBlob: () => {
          fetches += 1;
          return Promise.resolve();
        },
      }),
      say("m7", { blob }),
    );
    expect(fetches).toBe(0);
  });

  test("a duplicate is not fetched again", async () => {
    const blob = blobOf(Buffer.from("payload"));
    let fetches = 0;
    const opts = options({
      fetchBlob: () => {
        fetches += 1;
        return Promise.resolve();
      },
    });
    await routeEnvelope(opts, say("m8", { blob }));
    await routeEnvelope(opts, say("m8", { blob }));
    expect(fetches).toBe(1);
  });

  test("without a fetch hook a blob envelope is only spooled", async () => {
    const blob = blobOf(Buffer.from("payload"));
    const link = new FakeLink();
    await routeEnvelope(options({ link }), say("m9", { blob }));
    expect(link.sent).toHaveLength(1);
    expect(await blobs.has(blob.sha256)).toBe(false);
  });
});

describe("session ask", () => {
  test("the answer of the consent path is sent as the reply", async () => {
    const link = new FakeLink();
    const env = askEnv("a1");
    await routeEnvelope(
      options({
        link,
        onAsk: async (seen, reply) => {
          expect(seen).toEqual(env);
          await reply({ id: "r1", kind: "ask.reply", from: SELF, to: PEER, hop: 0, replyTo: env.id, ok: true, text: "42" });
        },
      }),
      env,
    );
    expect(link.sent[0]!.env).toMatchObject({ kind: "ask.reply", id: "r1", replyTo: "a1", text: "42" });
  });

  test("a retried ask is answered from the first run without a second side turn", async () => {
    const link = new FakeLink();
    let calls = 0;
    const opts = options({
      link,
      onAsk: async (env, reply) => {
        calls += 1;
        await reply({ id: "r2", kind: "ask.deny", from: SELF, to: PEER, hop: 0, replyTo: env.id, error: { code: "consent_denied", message: "no" } });
      },
    });
    const env = askEnv("a2");
    await routeEnvelope(opts, env);
    await routeEnvelope(opts, env);
    expect(calls).toBe(1);
    expect(link.sent.map((entry) => entry.env.id)).toEqual(["r2", "r2"]);
  });

  test("over the hourly budget the ask is denied with rate_limited", async () => {
    const link = new FakeLink();
    let calls = 0;
    const opts = options({
      link,
      onAsk: async (env, reply) => {
        calls += 1;
        await reply({ id: `r-${calls}`, kind: "ask.reply", from: SELF, to: PEER, hop: 0, replyTo: env.id, ok: true, text: "ok" });
      },
    });
    for (let i = 0; i < ASK_BUDGET_PER_HOUR; i++) await routeEnvelope(opts, askEnv(`a${i}`));
    expect(calls).toBe(ASK_BUDGET_PER_HOUR);
    await routeEnvelope(opts, askEnv("over"));
    expect(calls).toBe(ASK_BUDGET_PER_HOUR);
    expect(link.last().env).toMatchObject({ kind: "ask.deny", replyTo: "over", error: { code: "rate_limited" } });
  });

  test("the budget is per peer and the window slides", async () => {
    const link = new FakeLink();
    let calls = 0;
    const opts = options({
      link,
      onAsk: async (env, reply) => {
        calls += 1;
        await reply({ id: `r-${calls}`, kind: "ask.reply", from: SELF, to: env.from, hop: 0, replyTo: env.id, ok: true, text: "ok" });
      },
    });
    for (let i = 0; i < ASK_BUDGET_PER_HOUR; i++) await routeEnvelope(opts, askEnv(`b${i}`));
    // The budget follows the authenticated link, so another peer has its own.
    link.peerId = THIRD;
    await routeEnvelope(opts, { ...askEnv("third"), from: THIRD });
    expect(link.last().env).toMatchObject({ kind: "ask.reply", to: THIRD, replyTo: "third" });
    link.peerId = PEER;
    await routeEnvelope(opts, askEnv("still-over"));
    expect(link.last().env).toMatchObject({ kind: "ask.deny", replyTo: "still-over", error: { code: "rate_limited" } });
    clock.now += 3_600_001;
    await routeEnvelope(opts, askEnv("later"));
    expect(link.last().env).toMatchObject({ kind: "ask.reply", to: PEER, replyTo: "later" });
    expect(calls).toBe(ASK_BUDGET_PER_HOUR + 2);
  });

  test("an ask that started before the window and an expired memo are forgotten", async () => {
    const state = createSessionState();
    const link = new FakeLink();
    state.asks.set("old", { at: clock.now - 400_000, reply: Promise.resolve(say()) });
    let calls = 0;
    const opts = options({
      link,
      state,
      onAsk: async (env, reply) => {
        calls += 1;
        await reply({ id: "r-new", kind: "ask.reply", from: SELF, to: PEER, hop: 0, replyTo: env.id, ok: true, text: "ok" });
      },
    });
    await routeEnvelope(opts, askEnv("fresh"));
    expect(state.asks.has("old")).toBe(false);
    expect(state.asks.has("fresh")).toBe(true);
    expect(calls).toBe(1);
  });

  test("a failing consent path fails the link and the memo is dropped", async () => {
    const state = createSessionState();
    const link = new FakeLink();
    const opts = options({
      link,
      state,
      onAsk: () => Promise.reject(new PeerBusError("no_session", "nobody")),
    });
    await expect(routeEnvelope(opts, askEnv("a3"))).rejects.toMatchObject({ code: "no_session" });
    expect(state.asks.has("a3")).toBe(false);
    expect(link.sent).toEqual([]);
  });
});

describe("session blob.get", () => {
  const bytes = Buffer.concat([Buffer.from("PB/1 not a frame\n"), Buffer.from("payload bytes")]);

  test("an authorized fetch gets blob.ok, the exact bytes and blob.done", async () => {
    const blob = await storedBlob(bytes);
    const link = new FakeLink();
    await spool.append(say("e1", { blob }), clock.now);
    await routeEnvelope(options({ link }), {
      id: "g1",
      kind: "blob.get",
      from: PEER,
      to: SELF,
      hop: 0,
      replyTo: "e1",
      blob,
    });
    expect(link.sent.map((entry) => entry.env.kind)).toEqual(["blob.ok", "blob.done"]);
    expect(link.sent[0]!.env).toMatchObject({ replyTo: "e1", blob });
    expect(Buffer.concat(link.sent[0]!.raw)).toEqual(bytes);
    expect(link.sent[1]!.env).toMatchObject({ replyTo: "e1", blob });
    expect(link.sent[0]!.raw).toHaveLength(1);
  });

  test("the sender of an envelope may fetch the blob this daemon never stored in its spool", async () => {
    const blob = await storedBlob(bytes);
    const link = new FakeLink();
    const env = { ...say("e2", { blob }), from: SELF, to: PEER };
    await routeEnvelope(options({ link, sent: (id) => (id === "e2" ? env : undefined) }), {
      id: "g2",
      kind: "blob.get",
      from: PEER,
      to: SELF,
      hop: 0,
      replyTo: "e2",
      blob,
    });
    expect(link.sent[0]!.env).toMatchObject({ kind: "blob.ok", replyTo: "e2" });
  });

  test("a fetch for an envelope the requester is not part of is refused", async () => {
    const blob = await storedBlob(bytes);
    const link = new FakeLink();
    await spool.append({ ...say("e3", { blob }), from: THIRD }, clock.now);
    await routeEnvelope(options({ link }), { id: "g3", kind: "blob.get", from: PEER, to: SELF, hop: 0, replyTo: "e3", blob });
    expect(link.sent).toHaveLength(1);
    expect(link.sent[0]!.env).toMatchObject({ kind: "blob.err", replyTo: "e3", error: { code: "blob_unauthorized" } });
    expect(logs).toEqual([`${PEER}: blob.get refused: blob_unauthorized`]);
  });

  test("a fetch naming another digest than the envelope is refused", async () => {
    const blob = await storedBlob(bytes);
    const link = new FakeLink();
    await spool.append(say("e4", { blob }), clock.now);
    await routeEnvelope(options({ link }), {
      id: "g4",
      kind: "blob.get",
      from: PEER,
      to: SELF,
      hop: 0,
      replyTo: "e4",
      blob: { ...blob, sha256: "b".repeat(64) },
    });
    expect(link.sent[0]!.env).toMatchObject({ kind: "blob.err", error: { code: "blob_unauthorized" } });
  });

  test("a blob.get without replyTo fails the link", async () => {
    await expect(
      routeEnvelope(options(), { id: "g5", kind: "blob.get", from: PEER, to: SELF, hop: 0, blob: blobOf(bytes) }),
    ).rejects.toMatchObject({ code: "bad_envelope" });
  });

  test("a fetch for a blob missing from the store is refused as internal", async () => {
    const blob = blobOf(bytes);
    const link = new FakeLink();
    await spool.append(say("e6", { blob }), clock.now);
    await routeEnvelope(options({ link }), { id: "g6", kind: "blob.get", from: PEER, to: SELF, hop: 0, replyTo: "e6", blob });
    expect(link.sent[0]!.env).toMatchObject({ kind: "blob.err", error: { code: "internal" } });
    expect(logs).toEqual([`${PEER}: blob.get refused: internal`]);
  });

  test("one transfer per peer, MAX_BLOB_FETCHES_PER_MIN per minute, and the window slides", async () => {
    const blob = await storedBlob(bytes);
    const state = createSessionState();
    const link = new FakeLink();
    const opts = options({ link, state });
    await spool.append(say("e7", { blob }), clock.now);
    const get = (id: string): Envelope => ({ id, kind: "blob.get", from: PEER, to: SELF, hop: 0, replyTo: "e7", blob });

    // The first transfer is stuck mid-stream when the second request arrives.
    const streaming = Promise.withResolvers<void>();
    const realSendRaw = link.sendRaw.bind(link);
    let stalled = true;
    link.sendRaw = async (chunk) => {
      if (stalled) await streaming.promise;
      await realSendRaw(chunk);
    };
    const first = routeEnvelope(opts, get("g7"));
    await link.until("blob.ok");
    await routeEnvelope(opts, get("g7-concurrent"));
    expect(link.last().env).toMatchObject({ kind: "blob.err", replyTo: "e7", error: { code: "rate_limited" } });
    expect(state.blobsActive).toBe(1);
    expect(state.blobPeers).toEqual(new Set([PEER]));
    stalled = false;
    streaming.resolve();
    await first;
    expect(link.last().env).toMatchObject({ kind: "blob.done", replyTo: "e7" });
    expect(state.blobsActive).toBe(0);
    expect(state.blobPeers.size).toBe(0);

    // The refused request was never counted; the cap falls on the eleventh request of the minute.
    for (let i = 1; i < MAX_BLOB_FETCHES_PER_MIN; i++) await routeEnvelope(opts, get(`g7-${i}`));
    await routeEnvelope(opts, get("g7-over"));
    expect(link.last().env).toMatchObject({ kind: "blob.err", replyTo: "e7", error: { code: "rate_limited" } });

    clock.now += 60_001;
    const before = link.sent.length;
    await routeEnvelope(opts, get("g7-later"));
    expect(link.sent.slice(before).map((entry) => entry.env.kind)).toEqual(["blob.ok", "blob.done"]);
  });

  test("two peers cannot hold the two global slots at once", async () => {
    const blob = await storedBlob(bytes);
    const state = createSessionState();
    state.blobsActive = 2;
    const link = new FakeLink();
    await spool.append(say("e8", { blob }), clock.now);
    await routeEnvelope(options({ link, state }), { id: "g8", kind: "blob.get", from: PEER, to: SELF, hop: 0, replyTo: "e8", blob });
    expect(link.sent[0]!.env).toMatchObject({ kind: "blob.err", error: { code: "rate_limited" } });
    expect(state.blobsActive).toBe(2);
  });

  test("a transfer that fails midway releases its slot and pin", async () => {
    const blob = await storedBlob(bytes);
    const state = createSessionState();
    const link = new FakeLink();
    link.sendRaw = () => Promise.reject(new PeerBusError("internal", "socket gone"));
    await spool.append(say("e9", { blob }), clock.now);
    await expect(
      routeEnvelope(options({ link, state }), { id: "g9", kind: "blob.get", from: PEER, to: SELF, hop: 0, replyTo: "e9", blob }),
    ).rejects.toMatchObject({ code: "internal" });
    expect(state.blobsActive).toBe(0);
    expect(state.blobPeers.size).toBe(0);
    expect(await blobs.gc(clock.now)).toBe(0);
  });
});

describe("session other kinds", () => {
  test("blob.done unpins the blob", async () => {
    const tiny = new BlobStore(root, { quotaTotal: 1 });
    const file = join(root, "pinned.bin");
    await writeFile(file, Buffer.from("pinned"));
    const blob = { ...(await tiny.putFile(file)), name: "pinned.bin" };
    tiny.pin(blob.sha256, "e10");
    expect(await tiny.gc(clock.now)).toBe(0);
    await routeEnvelope(options({ blobs: tiny }), { id: "d1", kind: "blob.done", from: PEER, to: SELF, hop: 0, replyTo: "e10", blob });
    expect(await tiny.gc(clock.now)).toBe(1);
    expect(await tiny.has(blob.sha256)).toBe(false);
  });

  test("blob.done without a blob is ignored", async () => {
    const link = new FakeLink();
    await routeEnvelope(options({ link }), { id: "d2", kind: "blob.done", from: PEER, to: SELF, hop: 0, replyTo: "e12" });
    expect(link.sent).toEqual([]);
  });

  test("an error frame is logged by code only", async () => {
    await routeEnvelope(options(), {
      id: "x1",
      kind: "error",
      from: PEER,
      to: SELF,
      hop: 0,
      replyTo: "m1",
      error: { code: "rate_limited", message: "peer text that must not be logged" },
    });
    expect(logs).toEqual([`${PEER}: peer reported rate_limited`]);
  });

  test("an error frame without a code is logged as internal", async () => {
    await routeEnvelope(options(), { id: "x2", kind: "error", from: PEER, to: SELF, hop: 0, replyTo: "m1" });
    expect(logs).toEqual([`${PEER}: peer reported internal`]);
  });

  test("an ack for an unknown id is ignored", async () => {
    const link = new FakeLink();
    await routeEnvelope(options({ link }), { id: "k1", kind: "ack", from: PEER, to: SELF, hop: 0, replyTo: "never-sent" });
    expect(link.sent).toEqual([]);
    expect(logs).toEqual([`${PEER}: ack for unknown id`]);
  });

  test("a frame this side would never receive is ignored", async () => {
    const link = new FakeLink();
    await routeEnvelope(options({ link }), { id: "p1", kind: "blob.ok", from: PEER, to: SELF, hop: 0, replyTo: "m1", blob: blobOf(Buffer.from("x")) });
    expect(link.sent).toEqual([]);
    expect(logs).toEqual([`${PEER}: unexpected blob.ok`]);
  });
});

describe("prune", () => {
  test("drops the timestamps that left the window and keeps the rest", () => {
    const times = [1, 2, 3, 10];
    prune(times, 2);
    expect(times).toEqual([3, 10]);
    prune(times, 0);
    expect(times).toEqual([3, 10]);
    prune(times, 100);
    expect(times).toEqual([]);
    prune(times, 100);
    expect(times).toEqual([]);
  });
});
