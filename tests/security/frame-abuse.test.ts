import { afterEach, describe, expect, test } from "bun:test";
import { createHmac } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { connect, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { deriveKey } from "../../src/daemon/auth.ts";
import { BlobStore } from "../../src/daemon/blobs.ts";
import { parseConfig } from "../../src/daemon/config.ts";
import { Dedup } from "../../src/daemon/dedup.ts";
import { startServer, type RunningServer, type ServerOptions } from "../../src/daemon/server.ts";
import { Spool } from "../../src/daemon/spool.ts";
import type { Envelope } from "../../src/protocol/envelope.ts";
import { PeerBusError, type PeerBusCode } from "../../src/protocol/errors.ts";
import { decodeFrame, encodeFrame, FrameReader } from "../../src/protocol/frame.ts";
import { MAX_FRAME_BYTES, MAX_FRAMES_PER_MIN, MAX_JSON_DEPTH } from "../../src/protocol/limits.ts";

const SELF = "luxvtz";
const REA = "rea";
const MALLORY = "mallory";
const SECRET_REA = Buffer.alloc(32, 7);
const SECRET_MALLORY = Buffer.alloc(32, 9);

const pairKey = (secret: Buffer, a: string, b: string): Buffer => deriveKey(secret, a, b, "frame-mac");
const reaKey = pairKey(SECRET_REA, SELF, REA);
const malloryKey = pairKey(SECRET_MALLORY, SELF, MALLORY);

interface Node {
  readonly server: RunningServer;
  readonly spool: Spool;
  readonly logs: string[];
  readonly stored: Envelope[];
  readonly root: string;
}

const nodes: Node[] = [];
const sockets: Socket[] = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.destroy();
  for (const node of nodes.splice(0).reverse()) {
    await node.server.close();
    await rm(node.root, { recursive: true, force: true });
  }
});

/** Two configured peers with different secrets, so a MAC can be wrong in more than one way. */
async function node(over: Partial<ServerOptions> = {}): Promise<Node> {
  const root = await mkdtemp(join(tmpdir(), "peerbus-sec-frame-"));
  const dedup = new Dedup(root);
  await dedup.load(0);
  const spool = new Spool(root, dedup);
  const blobs = new BlobStore(root);
  const logs: string[] = [];
  const stored: Envelope[] = [];
  const config = parseConfig(
    JSON.stringify({
      self: { id: SELF, listen: { mode: "loopback", port: 1 } },
      peers: {
        [REA]: { host: "127.0.0.1", port: 1, node: "rea.example", ask: "allow" },
        [MALLORY]: { host: "127.0.0.1", port: 1, node: "mallory.example", ask: "allow" },
      },
      daemon: { script: null },
    }),
  );
  config.self.listen.port = 0; // parseConfig rejects port 0, so the ephemeral port is set afterwards
  const server = await startServer({
    config,
    secrets: new Map([
      [REA, SECRET_REA],
      [MALLORY, SECRET_MALLORY],
    ]),
    spool,
    blobs,
    nowMs: () => 1_000,
    log: (_level, message) => void logs.push(message),
    onAsk: async () => {},
    onStored: (env) => void stored.push(env),
    ...over,
  });
  const created: Node = { server, spool, logs, stored, root };
  nodes.push(created);
  return created;
}

function id(name: string): string {
  return `${name}-0000-4000-8000-000000000000`;
}

function say(from: string, envelopeId: string, extra: Partial<Envelope> = {}): Envelope {
  return { id: envelopeId, kind: "say", from, to: SELF, agent: "main", text: `hi ${envelopeId}`, hop: 0, ...extra };
}

const bodyOf = (env: unknown): string => Buffer.from(JSON.stringify(env), "utf8").toString("base64url");

/** A hand-built frame line: the MAC covers exactly the `from`, `to` and body that are on the wire. */
function frameLine(from: string, to: string, body: string, secret: Buffer): Buffer {
  const mac = createHmac("sha256", pairKey(secret, from, to))
    .update(`${from} ${to} ${body}`, "ascii")
    .digest("base64url");
  return Buffer.from(`PB/1 ${from} ${to} ${mac} ${body}\n`, "ascii");
}

function codeOf(run: () => unknown): PeerBusCode {
  try {
    run();
  } catch (error) {
    expect(error).toBeInstanceOf(PeerBusError);
    return (error as PeerBusError).code;
  }
  throw new Error("expected a PeerBusError");
}

async function waitFor(predicate: () => boolean, what: string): Promise<void> {
  const deadline = Date.now() + 3_000;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(1);
  }
}

/** A raw wire client: it speaks frames only, so every check exercises the daemon, not a library of ours. */
class Wire {
  readonly frames: Envelope[] = [];
  closed = false;
  readonly #socket: Socket;
  readonly #key: Buffer;
  #buffer = Buffer.alloc(0);

  private constructor(socket: Socket, key: Buffer) {
    this.#socket = socket;
    this.#key = key;
    socket.on("error", () => {});
    socket.on("close", () => (this.closed = true));
    socket.on("data", (chunk) => this.#feed(Buffer.from(chunk)));
  }

  static async connect(port: number, key: Buffer): Promise<Wire> {
    const socket = connect({ host: "127.0.0.1", port });
    sockets.push(socket);
    await once(socket, "connect");
    return new Wire(socket, key);
  }

  #feed(chunk: Buffer): void {
    this.#buffer = Buffer.concat([this.#buffer, chunk]);
    for (let nl = this.#buffer.indexOf(0x0a); nl !== -1; nl = this.#buffer.indexOf(0x0a)) {
      this.frames.push(decodeFrame(this.#buffer.subarray(0, nl + 1), this.#key));
      this.#buffer = this.#buffer.subarray(nl + 1);
    }
  }

  send(env: Envelope, key: Buffer = this.#key): void {
    this.#socket.write(encodeFrame(env, key));
  }

  raw(bytes: Buffer | string): void {
    this.#socket.write(bytes);
  }

  async until(kind: Envelope["kind"]): Promise<Envelope> {
    await waitFor(() => this.frames.some((env) => env.kind === kind), `a ${kind} frame`);
    return this.frames.find((env) => env.kind === kind)!;
  }

  async closedNow(): Promise<void> {
    await waitFor(() => this.closed, "the connection to close");
  }

  destroy(): void {
    this.#socket.destroy();
  }
}

/** A link that already passed identification, so a later failure is reported as a frame. */
async function identified(a: Node): Promise<Wire> {
  const wire = await Wire.connect(a.server.port, reaKey);
  wire.send(say(REA, id("hello")));
  await wire.until("ack");
  return wire;
}

describe("frame abuse", () => {
  test("a frame with no MAC field is rejected as bad_frame and nothing is spooled", async () => {
    const a = await node();
    const body = bodyOf(say(REA, id("nomac")));
    for (const line of [`PB/1 ${REA} ${SELF} ${body}\n`, `PB/1 ${REA} ${SELF}  ${body}\n`]) {
      expect(codeOf(() => decodeFrame(Buffer.from(line, "ascii"), reaKey))).toBe("bad_frame");
      const wire = await Wire.connect(a.server.port, reaKey);
      wire.raw(line);
      await wire.closedNow();
      expect(wire.frames).toEqual([]);
    }
    expect(a.stored).toEqual([]);
    expect(a.logs).toContain("unidentified: bad_frame");
    expect(a.server.connections()).toBe(0);
  });

  test("a frame MAC'd with the wrong pair key is dropped with bad_mac and no answer", async () => {
    const a = await node();
    const wire = await Wire.connect(a.server.port, reaKey);
    // The body claims `rea`, but the MAC was made with mallory's key.
    wire.raw(frameLine(REA, SELF, bodyOf(say(REA, id("wrongkey"))), SECRET_MALLORY));
    await wire.closedNow();
    expect(wire.frames).toEqual([]);
    expect(a.stored).toEqual([]);
    expect(a.server.connections()).toBe(0);
  });

  test("a frame whose MAC is valid for a different from is rejected as bad_mac", async () => {
    const a = await node();
    const honest = encodeFrame(say(REA, id("swapped")), reaKey).toString("ascii");
    const [, , to, mac, body] = honest.slice(0, -1).split(" ") as [string, string, string, string, string];
    // The `from` field is rewritten after the MAC was computed over it.
    const forged = Buffer.from(`PB/1 ${MALLORY} ${to} ${mac} ${body}\n`, "ascii");
    expect(codeOf(() => decodeFrame(forged, malloryKey))).toBe("bad_mac");

    const wire = await Wire.connect(a.server.port, reaKey);
    wire.raw(forged);
    await wire.closedNow();
    expect(wire.frames).toEqual([]);
    expect(a.stored).toEqual([]);
  });

  test("a frame with an extra field is rejected as bad_frame", async () => {
    const a = await node();
    const body = bodyOf(say(REA, id("extra")));
    const mac = createHmac("sha256", reaKey).update(`${REA} ${SELF} ${body}`, "ascii").digest("base64url");
    const line = `PB/1 ${REA} ${SELF} ${mac} ${body} extra\n`;
    expect(codeOf(() => decodeFrame(Buffer.from(line, "ascii"), reaKey))).toBe("bad_frame");

    const wire = await Wire.connect(a.server.port, reaKey);
    wire.raw(line);
    await wire.closedNow();
    expect(wire.frames).toEqual([]);
    expect(a.stored).toEqual([]);
  });

  test("a frame with a missing field is rejected as bad_frame", async () => {
    const a = await node();
    const body = bodyOf(say(REA, id("short")));
    const mac = createHmac("sha256", reaKey).update(`${REA} ${SELF} ${body}`, "ascii").digest("base64url");
    const line = `PB/1 ${REA} ${SELF} ${mac}\n`;
    expect(codeOf(() => decodeFrame(Buffer.from(line, "ascii"), reaKey))).toBe("bad_frame");

    const wire = await Wire.connect(a.server.port, reaKey);
    wire.raw(line);
    await wire.closedNow();
    expect(wire.frames).toEqual([]);
    expect(a.stored).toEqual([]);
  });

  test("a frame longer than MAX_FRAME_BYTES is destroyed without an answer", async () => {
    const a = await node();
    const wire = await Wire.connect(a.server.port, reaKey);
    const line = Buffer.alloc(MAX_FRAME_BYTES + 1, 0x61);
    line[line.byteLength - 1] = 0x0a;
    expect(codeOf(() => decodeFrame(line, reaKey))).toBe("bad_frame");
    wire.raw(line);
    await wire.closedNow();
    expect(wire.frames).toEqual([]);
    expect(a.stored).toEqual([]);
    expect(a.logs).toContain("unidentified: bad_frame");
  });

  test("a stream with no newline past the frame limit is destroyed", async () => {
    const a = await node();
    const reader = new FrameReader();
    expect(codeOf(() => reader.feed(Buffer.alloc(MAX_FRAME_BYTES + 1, 0x61)))).toBe("bad_frame");

    const wire = await Wire.connect(a.server.port, reaKey);
    wire.raw(Buffer.alloc(MAX_FRAME_BYTES + 1, 0x61));
    await wire.closedNow();
    expect(wire.frames).toEqual([]);
    expect(a.stored).toEqual([]);
  });

  test("a slow-loris client that never completes a frame is destroyed by the idle timeout", async () => {
    // The idle clock is a real `setTimeout` inside the server's own link, so it cannot be faked from here.
    const a = await node({ idleTimeoutMs: 120 });
    const wire = await Wire.connect(a.server.port, reaKey);
    // One byte at a time, forever: no line ever completes, so no frame is ever decoded.
    const drip = setInterval(() => wire.raw("P"), 20);
    try {
      await wire.closedNow();
    } finally {
      clearInterval(drip);
    }
    expect(wire.frames).toEqual([]);
    expect(a.stored).toEqual([]);
    expect(a.server.connections()).toBe(0);
  });

  test("MAX_FRAMES_PER_MIN exceeded gets exactly one error frame, then the socket is destroyed", async () => {
    const a = await node();
    const wire = await identified(a);
    // The hello frame already counted, so one frame fewer than the budget is sent before the last allowed one.
    for (let i = 0; i < MAX_FRAMES_PER_MIN - 2; i++) {
      wire.send({
        id: id(`f${i}`),
        kind: "error",
        from: REA,
        to: SELF,
        hop: 0,
        replyTo: id("noise"),
        error: { code: "internal", message: "internal" },
      });
    }
    const last = say(REA, id("last"));
    wire.send(last);
    await waitFor(() => wire.frames.some((env) => env.kind === "ack" && env.replyTo === last.id), "the last allowed ack");
    const over = say(REA, id("over"));
    wire.send(over);
    const error = await wire.until("error");
    expect(error).toMatchObject({ kind: "error", from: SELF, to: REA, replyTo: over.id, error: { code: "rate_limited" } });
    await wire.closedNow();
    expect(wire.frames.filter((env) => env.kind === "error")).toHaveLength(1);
    expect(await a.spool.find(over.id)).toBeUndefined();
    expect(a.logs).toContain(`${REA}: rate_limited`);
  });

  test("a peer that changes from mid-connection is answered bad_envelope and dropped", async () => {
    const a = await node();
    const wire = await identified(a);
    // The link is pinned to `rea`, so a frame claiming another sender is refused even with a valid MAC.
    wire.send(say(MALLORY, id("swap")), reaKey);
    const error = await wire.until("error");
    expect(error).toMatchObject({ kind: "error", replyTo: id("swap"), error: { code: "bad_envelope" } });
    await wire.closedNow();
    expect(await a.spool.find(id("swap"))).toBeUndefined();
    expect(a.stored.map((env) => env.id)).toEqual([id("hello")]);
  });

  test("a body that is valid base64url but not JSON is rejected as bad_envelope", async () => {
    const a = await node();
    const wire = await identified(a);
    wire.raw(frameLine(REA, SELF, Buffer.from("not json at all", "utf8").toString("base64url"), SECRET_REA));
    expect(await wire.until("error")).toMatchObject({ error: { code: "bad_envelope" } });
    await wire.closedNow();
    expect(a.stored.map((env) => env.id)).toEqual([id("hello")]);
  });

  test("a JSON body nested deeper than MAX_JSON_DEPTH is rejected as bad_envelope", async () => {
    const a = await node();
    const wire = await identified(a);
    const deep = `${"{\"a\":".repeat(MAX_JSON_DEPTH + 1)}1${"}".repeat(MAX_JSON_DEPTH + 1)}`;
    wire.raw(frameLine(REA, SELF, Buffer.from(deep, "utf8").toString("base64url"), SECRET_REA));
    expect(await wire.until("error")).toMatchObject({ error: { code: "bad_envelope" } });
    await wire.closedNow();
    expect(a.stored.map((env) => env.id)).toEqual([id("hello")]);
  });

  test("a body with a duplicate key is rejected as bad_envelope", async () => {
    const a = await node();
    const wire = await identified(a);
    const env = say(REA, id("dupe"));
    const duplicated = JSON.stringify(env).replace(`"id":"${env.id}"`, `"id":"other","id":"${env.id}"`);
    wire.raw(frameLine(REA, SELF, Buffer.from(duplicated, "utf8").toString("base64url"), SECRET_REA));
    expect(await wire.until("error")).toMatchObject({ error: { code: "bad_envelope" } });
    await wire.closedNow();
    expect(await a.spool.find(env.id)).toBeUndefined();
  });

  test("a body containing __proto__ is rejected and pollutes no prototype", async () => {
    const a = await node();
    const wire = await identified(a);
    const env = say(REA, id("proto"));
    const polluted = `{"__proto__":{"polluted":true},${JSON.stringify(env).slice(1)}`;
    wire.raw(frameLine(REA, SELF, Buffer.from(polluted, "utf8").toString("base64url"), SECRET_REA));
    expect(await wire.until("error")).toMatchObject({ error: { code: "bad_envelope" } });
    await wire.closedNow();
    expect(await a.spool.find(env.id)).toBeUndefined();
    expect(({} as Record<string, unknown>)["polluted"]).toBeUndefined();
  });

  test("a text with control characters is rejected as bad_envelope", async () => {
    const a = await node();
    const wire = await identified(a);
    const env = say(REA, id("ctrl"), { text: "hi there" });
    wire.raw(frameLine(REA, SELF, bodyOf(env), SECRET_REA));
    expect(await wire.until("error")).toMatchObject({ error: { code: "bad_envelope" } });
    await wire.closedNow();
    expect(await a.spool.find(env.id)).toBeUndefined();
  });

  test("a blob.sha256 that is not 64 hex is rejected as bad_envelope", async () => {
    const a = await node();
    const wire = await identified(a);
    const env = say(REA, id("digest"), { blob: { sha256: "../../etc/passwd", size: 1, name: "n" } });
    wire.raw(frameLine(REA, SELF, bodyOf(env), SECRET_REA));
    expect(await wire.until("error")).toMatchObject({ error: { code: "bad_envelope" } });
    await wire.closedNow();
    expect(await a.spool.find(env.id)).toBeUndefined();
  });
});

/** The MAC of a frame the daemon accepted must never travel back in an error, and neither must the body. */
test("an error frame carries a code and never the body or the MAC", async () => {
  const a = await node();
  const wire = await identified(a);
  const env = say(REA, id("leak"), { text: "secret-text" });
  const body = bodyOf(env);
  const mac = createHmac("sha256", reaKey).update(`${REA} ${SELF} ${body}`, "ascii").digest("base64url");
  wire.raw(Buffer.from(`PB/1 ${REA} ${SELF} ${mac} ${body} tail\n`, "ascii"));
  const error = await wire.until("error");
  const text = JSON.stringify(error);
  expect(text).not.toContain("secret-text");
  expect(text).not.toContain(body);
  expect(text).not.toContain(mac);
  expect(error.error).toEqual({ code: "bad_frame", message: "bad_frame" });
  await wire.closedNow();
});
