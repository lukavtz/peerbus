import { afterEach, describe, expect, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { connect, createServer, Socket, type Server } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { deriveKey } from "../../../src/daemon/auth.ts";
import { BlobStore, type BlobLimits } from "../../../src/daemon/blobs.ts";
import type { Config } from "../../../src/daemon/config.ts";
import { createOutbound, rawSource, type Outbound } from "../../../src/daemon/outbound.ts";
import type { Envelope } from "../../../src/protocol/envelope.ts";
import { decodeFrame, encodeFrame, FrameReader } from "../../../src/protocol/frame.ts";
import { SEND_BACKOFF_MS } from "../../../src/protocol/limits.ts";

const SELF = "luxvtz";
const PEER = "rea";
const SECRET = Buffer.alloc(32, 7);
const KEY = deriveKey(SECRET, SELF, PEER, "frame-mac");

interface Conn {
  send(env: Envelope): void;
  write(bytes: Buffer): void;
  end(): void;
}

/** A peer that speaks the wire protocol over a real socket, so the outbound link is the real thing. */
class FakePeer {
  readonly frames: Envelope[] = [];
  readonly lines: Buffer[] = [];
  onFrame: (env: Envelope, conn: Conn) => void = () => {};
  readonly #server: Server = createServer();
  readonly #sockets = new Set<Socket>();

  constructor() {
    this.#server.on("connection", (socket) => {
      this.#sockets.add(socket);
      const reader = new FrameReader();
      const conn: Conn = {
        send: (env) => void socket.write(encodeFrame(env, KEY)),
        write: (bytes) => void socket.write(bytes),
        end: () => socket.end(),
      };
      socket.on("error", () => {});
      socket.on("data", (chunk) => {
        for (const line of reader.feed(Buffer.from(chunk))) {
          this.lines.push(line);
          const env = decodeFrame(line, KEY);
          this.frames.push(env);
          this.onFrame(env, conn);
        }
      });
    });
  }

  async start(): Promise<number> {
    await new Promise<void>((resolve) => this.#server.listen(0, "127.0.0.1", resolve));
    return (this.#server.address() as { port: number }).port;
  }

  async close(): Promise<void> {
    for (const socket of this.#sockets) socket.destroy();
    await new Promise<void>((resolve) => this.#server.close(() => resolve()));
  }
}

/** Holds every backoff until the test releases it, and records the delay that was asked for. */
class Sleeper {
  readonly delays: number[] = [];
  #gates: Array<() => void> = [];

  readonly sleep = (ms: number): Promise<void> => {
    this.delays.push(ms);
    return new Promise<void>((resolve) => this.#gates.push(resolve));
  };

  get waiting(): number {
    return this.#gates.length;
  }

  release(): void {
    this.#gates.shift()?.();
  }

  releaseAll(): void {
    for (const gate of this.#gates.splice(0)) gate();
  }
}

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

/** One event-loop turn: enough for every microtask a released gate unblocks. */
function turn(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

/** Whether a promise already settled, decided by event-loop turns rather than by a clock. */
async function settled(promise: Promise<unknown>): Promise<boolean> {
  let done = false;
  void promise.then(
    () => (done = true),
    () => (done = true),
  );
  for (let i = 0; i < 5 && !done; i++) await turn();
  return done;
}

async function waitFor(predicate: () => boolean, what: string): Promise<void> {
  const deadline = Date.now() + 3_000;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(1);
  }
}

function config(port: number, extra: { host?: string; ip?: string } = {}): Config {
  return {
    self: { id: SELF, listen: { mode: "loopback", port: 1 } },
    peers: { [PEER]: { host: extra.host ?? "127.0.0.1", port, node: "rea.example", ask: "allow", ...(extra.ip === undefined ? {} : { ip: extra.ip }) } },
    daemon: { script: null },
  };
}

function say(id: string): Envelope {
  return { id, kind: "say", from: SELF, to: PEER, agent: "main", text: `hi ${id}`, hop: 0 };
}

function reply(kind: Envelope["kind"], replyTo: string, extra: Partial<Envelope> = {}): Envelope {
  return { id: randomUUID(), kind, from: PEER, to: SELF, hop: 0, replyTo, ...extra };
}

function ask(id: string): Envelope {
  return {
    id,
    kind: "ask",
    from: SELF,
    to: PEER,
    agent: "main",
    text: "how many?",
    hop: 0,
    ask: { maxTokens: 100, maxContextBytes: 1000, timeoutMs: 5_000 },
  };
}

interface Harness {
  peer: FakePeer;
  out: Outbound;
  sleeper: Sleeper;
  logs: string[];
  blobs: BlobStore;
  root: string;
}

async function harness(
  extra: {
    host?: string;
    ip?: string;
    connect?: (o: { host: string; port: number }) => Socket;
    connectTimeoutMs?: number;
    blobLimits?: Partial<BlobLimits>;
  } = {},
): Promise<Harness> {
  const peer = new FakePeer();
  const port = await peer.start();
  const root = await mkdtemp(join(tmpdir(), "peerbus-outbound-"));
  const blobs = new BlobStore(root, extra.blobLimits);
  const sleeper = new Sleeper();
  const logs: string[] = [];
  const out = createOutbound({
    config: config(port, extra),
    secrets: new Map([[PEER, SECRET]]),
    blobs,
    nowMs: () => 1_000,
    log: (_level, message) => void logs.push(message),
    sleep: sleeper.sleep,
    ...(extra.connect === undefined ? {} : { connect: extra.connect }),
    ...(extra.connectTimeoutMs === undefined ? {} : { connectTimeoutMs: extra.connectTimeoutMs }),
  });
  cleanups.push(async () => {
    sleeper.releaseAll();
    await out.close();
    await peer.close();
    await rm(root, { recursive: true, force: true });
  });
  return { peer, out, sleeper, logs, blobs, root };
}

describe("outbound send", () => {
  test("an ack on the first attempt is delivered and nothing is retried", async () => {
    const { peer, out, sleeper } = await harness();
    peer.onFrame = (env, conn) => conn.send(reply("ack", env.id));
    expect(await out.send(PEER, say("m1"), 5_000)).toEqual({ outcome: "delivered" });
    // The ack may land while the sender is already parked in its first backoff; releasing it must not resend.
    sleeper.releaseAll();
    await turn();
    expect(peer.frames).toHaveLength(1);
  });

  test("an ack with dup is reported as duplicate", async () => {
    const { peer, out } = await harness();
    peer.onFrame = (env, conn) => conn.send(reply("ack", env.id, { dup: true }));
    expect(await out.send(PEER, say("m2"), 5_000)).toEqual({ outcome: "duplicate" });
  });

  test("an error frame rejects with its code and ends the retries", async () => {
    const { peer, out, sleeper } = await harness();
    peer.onFrame = (env, conn) => conn.send(reply("error", env.id, { error: { code: "spool_full", message: "spool_full" } }));
    expect(await out.send(PEER, say("m3"), 5_000)).toEqual({ outcome: "rejected", code: "spool_full" });
    sleeper.releaseAll();
    await turn();
    expect(peer.frames).toHaveLength(1);
  });

  test("a reply for an id nobody is waiting on is ignored", async () => {
    const { peer, out, logs } = await harness();
    let conn: Conn | undefined;
    peer.onFrame = (env, seen) => {
      conn = seen;
      seen.send(reply("ack", env.id));
    };
    await out.send(PEER, say("m16"), 5_000);
    conn!.send(reply("ack", "never-sent"));
    conn!.send(reply("ask.reply", "never-sent", { ok: true, text: "x" }));
    conn!.send(reply("blob.done", "never-sent", { blob: { sha256: "a".repeat(64), size: 1, name: "n" } }));
    // An `ack` must carry a replyTo, so the "no replyTo at all" case uses a blob.done, which needs one too: nothing is logged for it.
    await waitFor(() => logs.filter((line) => line.includes("for unknown id")).length === 2, "the two ignored replies");
    expect(logs.filter((line) => line.includes("for unknown id"))).toEqual([
      `${PEER}: ack for unknown id`,
      `${PEER}: ask.reply for unknown id`,
    ]);
  });

  test("a reply the pending send never asked for is rejected as internal", async () => {
    const { peer, out } = await harness();
    peer.onFrame = (env, conn) => conn.send(reply("ask.deny", env.id, { error: { code: "consent_denied", message: "no" } }));
    expect(await out.send(PEER, say("m4"), 5_000)).toEqual({ outcome: "rejected", code: "internal" });
  });

  test("no answer within waitMs is pending while the retries continue", async () => {
    const { peer, out, sleeper } = await harness();
    const result = await out.send(PEER, say("m5"), 25);
    expect(result).toEqual({ outcome: "pending", id: "m5" });
    await waitFor(() => peer.frames.length === 1, "the first attempt");
    sleeper.release();
    await waitFor(() => peer.frames.length === 2 && sleeper.waiting === 1, "the second attempt");
    expect(await out.send(PEER, say("m6"), 1)).toEqual({ outcome: "pending", id: "m6" });
  });

  test("eight attempts follow SEND_BACKOFF_MS, resend the same bytes, then time out", async () => {
    const { peer, out, sleeper } = await harness();
    const result = out.send(PEER, say("m7"), 60_000);
    for (let i = 1; i <= SEND_BACKOFF_MS.length; i++) {
      await waitFor(() => peer.lines.length === i && sleeper.waiting === 1, `attempt ${i}`);
      sleeper.release();
    }
    expect(await result).toEqual({ outcome: "rejected", code: "timeout" });
    expect(sleeper.delays).toEqual([...SEND_BACKOFF_MS]);
    expect(peer.lines).toHaveLength(8);
    const first = peer.lines[0]!.toString("hex");
    for (const line of peer.lines) expect(line.toString("hex")).toBe(first);
  });

  test("a peer that cannot be reached is retried and then times out", async () => {
    const closed = createServer();
    await new Promise<void>((resolve) => closed.listen(0, "127.0.0.1", resolve));
    const port = (closed.address() as { port: number }).port;
    await new Promise<void>((resolve) => closed.close(() => resolve()));
    const root = await mkdtemp(join(tmpdir(), "peerbus-outbound-"));
    const sleeper = new Sleeper();
    const logs: string[] = [];
    const out = createOutbound({
      config: config(port),
      secrets: new Map([[PEER, SECRET]]),
      blobs: new BlobStore(root),
      nowMs: () => 1_000,
      log: (_level, message) => void logs.push(message),
      sleep: sleeper.sleep,
    });
    cleanups.push(async () => {
      sleeper.releaseAll();
      await out.close();
      await rm(root, { recursive: true, force: true });
    });
    const result = out.send(PEER, say("m8"), 60_000);
    for (let i = 1; i <= SEND_BACKOFF_MS.length; i++) {
      await waitFor(() => sleeper.waiting === 1, `attempt ${i}`);
      sleeper.release();
    }
    expect(await result).toEqual({ outcome: "rejected", code: "timeout" });
    expect(logs.filter((line) => line.includes("attempt"))).toHaveLength(8);
  });

  test("an unknown peer is rejected without a connection", async () => {
    const { out } = await harness();
    const root = await mkdtemp(join(tmpdir(), "peerbus-outbound-"));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const stranger = createOutbound({
      config: { self: { id: SELF, listen: { mode: "loopback", port: 1 } }, peers: {}, daemon: { script: null } },
      secrets: new Map(),
      blobs: new BlobStore(root),
      nowMs: () => 1_000,
      log: () => {},
      sleep: () => Promise.resolve(),
    });
    cleanups.push(() => stranger.close());
    expect(await stranger.send("nobody", say("m9"), 10)).toEqual({ outcome: "rejected", code: "unknown_peer" });
  });

  test("ENOTFOUND falls back to the configured ip", async () => {
    const hosts: string[] = [];
    const { peer, out } = await harness({
      host: "rea.example",
      ip: "127.0.0.1",
      connect: ({ host, port }) => {
        hosts.push(host);
        if (host !== "rea.example") return connect({ host, port });
        const socket = new Socket();
        queueMicrotask(() => socket.destroy(Object.assign(new Error("getaddrinfo ENOTFOUND"), { code: "ENOTFOUND" })));
        return socket;
      },
    });
    peer.onFrame = (env, conn) => conn.send(reply("ack", env.id));
    expect(await out.send(PEER, say("m10"), 5_000)).toEqual({ outcome: "delivered" });
    expect(hosts).toEqual(["rea.example", "127.0.0.1"]);
  });

  test("a connect that never completes times out", async () => {
    const { out, sleeper, logs } = await harness({
      connect: () => new Socket(),
      connectTimeoutMs: 20,
    });
    const result = out.send(PEER, say("m11"), 60_000);
    for (let i = 1; i <= SEND_BACKOFF_MS.length; i++) {
      await waitFor(() => logs.filter((line) => line.includes("attempt")).length === i && sleeper.waiting === 1, `attempt ${i}`);
      sleeper.release();
    }
    expect(await result).toEqual({ outcome: "rejected", code: "timeout" });
    expect(logs.filter((line) => line.includes("attempt 1 failed: timeout"))).toHaveLength(1);
  });

  test("closing resolves a pending send and refuses the next one", async () => {
    const { peer, out } = await harness();
    const pending = out.send(PEER, say("m12"), 60_000);
    await waitFor(() => peer.frames.length === 1, "the first attempt");
    await out.close();
    expect(await pending).toEqual({ outcome: "rejected", code: "internal" });
    expect(await out.send(PEER, say("m13"), 10)).toEqual({ outcome: "rejected", code: "internal" });
  });
});

describe("outbound ask", () => {
  test("ask.reply resolves with the text", async () => {
    const { peer, out } = await harness();
    peer.onFrame = (env, conn) => conn.send(reply("ask.reply", env.id, { ok: true, text: "42" }));
    expect(await out.ask(PEER, ask("a1"), 5_000)).toEqual({ ok: true, text: "42" });
  });

  test("ask.deny resolves with the refusal code", async () => {
    const { peer, out } = await harness();
    peer.onFrame = (env, conn) => conn.send(reply("ask.deny", env.id, { error: { code: "consent_denied", message: "no" } }));
    expect(await out.ask(PEER, ask("a2"), 5_000)).toEqual({ ok: false, code: "consent_denied" });
  });

  test("an error frame answers an ask with its code", async () => {
    const { peer, out } = await harness();
    peer.onFrame = (env, conn) => conn.send(reply("error", env.id, { error: { code: "rate_limited", message: "rate_limited" } }));
    expect(await out.ask(PEER, ask("a3"), 5_000)).toEqual({ ok: false, code: "rate_limited" });
  });

  test("an ack is not an answer to an ask", async () => {
    const { peer, out } = await harness();
    peer.onFrame = (env, conn) => conn.send(reply("ack", env.id));
    expect(await out.ask(PEER, ask("a4"), 5_000)).toEqual({ ok: false, code: "internal" });
  });

  test("silence times out and stops the retries", async () => {
    const { peer, out, sleeper } = await harness();
    expect(await out.ask(PEER, ask("a5"), 25)).toEqual({ ok: false, code: "timeout" });
    await waitFor(() => peer.frames.length === 1 && sleeper.waiting === 1, "the first attempt");
    sleeper.releaseAll();
    await turn();
    expect(peer.frames).toHaveLength(1);
  });

  test("an unknown peer and a closed outbound answer without connecting", async () => {
    const { out } = await harness();
    await out.close();
    expect(await out.ask(PEER, ask("a6"), 10)).toEqual({ ok: false, code: "internal" });
    const root = await mkdtemp(join(tmpdir(), "peerbus-outbound-"));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const stranger = createOutbound({
      config: { self: { id: SELF, listen: { mode: "loopback", port: 1 } }, peers: {}, daemon: { script: null } },
      secrets: new Map(),
      blobs: new BlobStore(root),
      nowMs: () => 1_000,
      log: () => {},
      sleep: () => Promise.resolve(),
    });
    cleanups.push(() => stranger.close());
    expect(await stranger.ask("nobody", ask("a7"), 10)).toEqual({ ok: false, code: "unknown_peer" });
  });
});

describe("outbound fetchBlob", () => {
  const bytes = Buffer.from("payload bytes for the blob store");
  const sha256 = createHash("sha256").update(bytes).digest("hex");
  const blob = { sha256, size: bytes.byteLength, name: "note.txt" };

  test("a blob.ok stream is stored under its digest", async () => {
    const { peer, out, blobs } = await harness();
    peer.onFrame = (env, conn) => {
      conn.send(reply("blob.ok", env.replyTo!, { blob }));
      conn.write(bytes);
      conn.send(reply("blob.done", env.replyTo!, { blob }));
    };
    await out.fetchBlob(PEER, "env-1", blob);
    expect(await blobs.has(sha256)).toBe(true);
    expect(await readFile(blobs.pathFor(sha256))).toEqual(bytes);
    expect(peer.frames[0]).toMatchObject({ kind: "blob.get", replyTo: "env-1", blob });
  });

  test("a refused fetch rejects with the peer code", async () => {
    const { peer, out } = await harness();
    peer.onFrame = (env, conn) => conn.send(reply("blob.err", env.replyTo!, { error: { code: "blob_unauthorized", message: "no" } }));
    await expect(out.fetchBlob(PEER, "env-2", blob)).rejects.toMatchObject({ code: "blob_unauthorized" });
    await waitFor(() => peer.frames.length === 1, "the request");
  });

  test("a corrupted stream rejects and closes the link", async () => {
    const { peer, out, logs } = await harness();
    const wrong = { ...blob, sha256: createHash("sha256").update("something else").digest("hex") };
    peer.onFrame = (env, conn) => {
      conn.send(reply("blob.ok", env.replyTo!, { blob: wrong }));
      conn.write(bytes);
      conn.send(reply("blob.done", env.replyTo!, { blob: wrong }));
    };
    await expect(out.fetchBlob(PEER, "env-3", wrong)).rejects.toMatchObject({ code: "blob_corrupt" });
    await waitFor(() => logs.some((line) => line.includes("link closed")), "the link close");
  });

  test("a stream shorter than announced rejects", async () => {
    const { peer, out } = await harness();
    peer.onFrame = (env, conn) => {
      conn.send(reply("blob.ok", env.replyTo!, { blob }));
      conn.write(bytes.subarray(0, 5));
      conn.end();
    };
    await expect(out.fetchBlob(PEER, "env-4", blob)).rejects.toMatchObject({ code: "bad_frame" });
    await waitFor(() => peer.frames.length === 1, "the request");
  });

  test("an unsolicited blob.ok closes the link", async () => {
    const { peer, out, logs } = await harness();
    let conn: Conn | undefined;
    peer.onFrame = (env, seen) => {
      conn = seen;
      seen.send(reply("ack", env.id));
    };
    await out.send(PEER, say("m14"), 5_000);
    conn!.send(reply("blob.ok", "unknown", { blob }));
    await waitFor(() => logs.some((line) => line.includes("blob.ok for unknown id")), "the refusal");
    await waitFor(() => logs.some((line) => line.includes("link closed")), "the link close");
  });

  test("closing rejects a fetch that is waiting for its stream", async () => {
    const { peer, out } = await harness();
    const fetch = out.fetchBlob(PEER, "env-5", blob);
    await waitFor(() => peer.frames.length === 1, "the request");
    await out.close();
    await expect(fetch).rejects.toMatchObject({ code: "internal" });
    await expect(out.fetchBlob(PEER, "env-6", blob)).rejects.toMatchObject({ code: "internal" });
  });

  test("a second fetch for the same envelope waits for the one in flight", async () => {
    const { peer, out, blobs } = await harness();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    peer.onFrame = async (env, conn) => {
      await gate;
      conn.send(reply("blob.ok", env.replyTo!, { blob }));
      conn.write(bytes);
      conn.send(reply("blob.done", env.replyTo!, { blob }));
    };
    const first = out.fetchBlob(PEER, "env-7", blob);
    await waitFor(() => peer.frames.length === 1, "the first request");
    const second = out.fetchBlob(PEER, "env-7", blob);
    await turn();
    expect(peer.frames).toHaveLength(1);
    release();
    await Promise.all([first, second]);
    expect(await blobs.has(sha256)).toBe(true);
  });

  test("a blob stream arriving in many small pieces is reassembled", async () => {
    const { peer, out, blobs } = await harness();
    peer.onFrame = (env, conn) => {
      conn.send(reply("blob.ok", env.replyTo!, { blob }));
      for (const byte of bytes) conn.write(Buffer.of(byte));
      conn.send(reply("blob.done", env.replyTo!, { blob }));
    };
    await out.fetchBlob(PEER, "env-8", blob);
    expect(await readFile(blobs.pathFor(sha256))).toEqual(bytes);
  });

  test("a store that gives up first fails the fetch with its code", async () => {
    const { peer, out, logs } = await harness({ blobLimits: { maxBytes: 4 } });
    peer.onFrame = (env, conn) => {
      conn.send(reply("blob.ok", env.replyTo!, { blob }));
      conn.write(bytes);
      conn.send(reply("blob.done", env.replyTo!, { blob }));
    };
    await expect(out.fetchBlob(PEER, "env-9", blob)).rejects.toMatchObject({ code: "blob_too_large" });
    await waitFor(() => logs.some((line) => line.includes("link closed")), "the link close");
  });

  test("a blob-bearing envelope is remembered as sent", async () => {
    const { peer, out, root } = await harness();
    const file = join(root, "note.txt");
    await writeFile(file, bytes);
    const stored = await new BlobStore(root).putFile(file);
    const env: Envelope = { ...say("m15"), blob: { ...stored, name: "note.txt" } };
    peer.onFrame = (seen, conn) => conn.send(reply("ack", seen.id));
    await out.send(PEER, env, 5_000);
    expect(out.sent("m15")).toEqual(env);
    expect(out.sent("other")).toBeUndefined();
  });
});

describe("rawSource", () => {
  const chunkA = Buffer.from("aaaa");
  const chunkB = Buffer.from("bbbb");

  test("a chunk pushed after the consumer drained the previous one is still delivered", async () => {
    const source = rawSource();
    const iterator = source.chunks[Symbol.asyncIterator]();
    const first = iterator.next();
    const pushed = source.push(chunkA);
    expect(await first).toEqual({ value: chunkA, done: false });
    await pushed;
    const second = iterator.next();
    source.push(chunkB);
    source.end();
    expect(await second).toEqual({ value: chunkB, done: false });
    expect(await iterator.next()).toEqual({ value: undefined, done: true });
  });

  test("a slow consumer throttles push", async () => {
    const source = rawSource();
    const pushed = source.push(chunkA);
    expect(await settled(pushed)).toBe(false);
    const first = source.chunks[Symbol.asyncIterator]().next();
    await pushed;
    expect(await first).toEqual({ value: chunkA, done: false });
    source.end();
  });

  test("the iterator terminates only after end", async () => {
    const source = rawSource();
    const iterator = source.chunks[Symbol.asyncIterator]();
    source.push(chunkA);
    source.push(chunkB);
    expect(await iterator.next()).toEqual({ value: chunkA, done: false });
    expect(await iterator.next()).toEqual({ value: chunkB, done: false });
    const closing = iterator.next();
    expect(await settled(closing)).toBe(false);
    source.end();
    expect(await closing).toEqual({ value: undefined, done: true });
  });

  test("end wakes a blocked push", async () => {
    const source = rawSource();
    const pushed = source.push(chunkA);
    expect(await settled(pushed)).toBe(false);
    source.end();
    await pushed;
  });
});
