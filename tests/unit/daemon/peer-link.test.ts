import { afterEach, describe, expect, test } from "bun:test";
import { createHmac, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { connect, createServer, type Server, type Socket } from "node:net";
import { deriveKey } from "../../../src/daemon/auth.ts";
import { PeerLink } from "../../../src/daemon/peer-link.ts";
import type { Envelope } from "../../../src/protocol/envelope.ts";
import { PeerBusError } from "../../../src/protocol/errors.ts";
import { decodeFrame, encodeFrame, FrameReader } from "../../../src/protocol/frame.ts";
import { MAX_FRAME_BYTES, MAX_FRAMES_PER_MIN } from "../../../src/protocol/limits.ts";

const SELF = "luxvtz";
const PEER = "rea";
const OTHER = "bob";
const KEY = deriveKey(Buffer.alloc(32, 7), SELF, PEER, "frame-mac");
const OTHER_KEY = deriveKey(Buffer.alloc(32, 9), SELF, OTHER, "frame-mac");
const SHA = "a".repeat(64);

interface Hooks {
  idleTimeoutMs?: number;
  keyFor?: (peerId: string) => Buffer | undefined;
  onEnvelope?: (env: Envelope, link: PeerLink) => Promise<void>;
  onIdentified?: (peerId: string) => Promise<void>;
}

interface Harness {
  client: Socket;
  socket: Socket;
  link: PeerLink;
  /** Envelopes the link routed. */
  envelopes: Envelope[];
  /** Frames the link sent to the client. */
  frames: Envelope[];
  closes: string[];
  logs: string[];
  identified: string[];
  clientErrors: string[];
  clock: { now: number };
  stop(): Promise<void>;
}

const open: Harness[] = [];

afterEach(async () => {
  for (const h of open.splice(0).reverse()) await h.stop();
});

/** Real platform time: the idle and handshake clocks under test are the socket's own. */
function tick(ms: number): Promise<void> {
  return Bun.sleep(ms);
}

async function waitFor(predicate: () => boolean, what: string): Promise<void> {
  const deadline = Date.now() + 3_000;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(1);
  }
}

/** Writes, then waits until the bytes are flushed or the socket is gone. */
async function writeAll(socket: Socket, bytes: Buffer): Promise<void> {
  if (socket.destroyed || socket.write(bytes)) return;
  await new Promise<void>((resolve) => {
    const done = (): void => {
      socket.off("drain", done);
      socket.off("close", done);
      socket.off("error", done);
      resolve();
    };
    socket.on("drain", done);
    socket.on("close", done);
    socket.on("error", done);
  });
}

/** Builds a frame without validating the envelope, so the link is the one that judges it. */
function forge(env: object, from: string, to: string, key: Buffer): Buffer {
  const body = Buffer.from(JSON.stringify(env), "utf8").toString("base64url");
  const mac = createHmac("sha256", key).update(`${from} ${to} ${body}`, "ascii").digest("base64url");
  return Buffer.from(`PB/1 ${from} ${to} ${mac} ${body}\n`, "ascii");
}

function say(from = PEER, to = SELF): Envelope {
  return { id: randomUUID(), kind: "say", from, to, agent: "main", text: "hi", hop: 0 };
}

function inbox(): Envelope {
  return { id: randomUUID(), kind: "inbox", from: PEER, to: SELF, text: "x", hop: 0 };
}

function blobOk(size: number): Envelope {
  return { id: randomUUID(), kind: "blob.ok", from: PEER, to: SELF, hop: 0, replyTo: "req-1", blob: { sha256: SHA, size, name: "n.bin" } };
}

async function harness(hooks: Hooks = {}): Promise<Harness> {
  let link!: PeerLink;
  const envelopes: Envelope[] = [];
  const closes: string[] = [];
  const logs: string[] = [];
  const identified: string[] = [];
  const clock = { now: 1_000 };
  let socket!: Socket;
  const server: Server = createServer((accepted) => {
    socket = accepted;
    link = new PeerLink({
      selfId: SELF,
      keyFor: hooks.keyFor ?? ((peerId) => (peerId === PEER ? KEY : peerId === OTHER ? OTHER_KEY : undefined)),
      socket: accepted,
      nowMs: () => clock.now,
      log: (_level, message) => void logs.push(message),
      onEnvelope: async (env) => {
        envelopes.push(env);
        await hooks.onEnvelope?.(env, link);
      },
      onIdentified: async (peerId) => {
        identified.push(peerId);
        await hooks.onIdentified?.(peerId);
      },
      onClose: (reason) => void closes.push(reason),
      idleTimeoutMs: hooks.idleTimeoutMs ?? 2_000,
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = (server.address() as { port: number }).port;
  const client = connect({ host: "127.0.0.1", port });
  await once(client, "connect");
  const frames: Envelope[] = [];
  const clientErrors: string[] = [];
  const reader = new FrameReader();
  client.on("error", () => {});
  client.on("data", (chunk) => {
    try {
      for (const line of reader.feed(Buffer.from(chunk))) frames.push(decodeFrame(line, KEY));
    } catch (error) {
      clientErrors.push(String(error));
    }
  });
  const h: Harness = {
    client,
    socket,
    link,
    envelopes,
    frames,
    closes,
    logs,
    identified,
    clientErrors,
    clock,
    stop: async () => {
      link.close("test end");
      client.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
  open.push(h);
  await waitFor(() => link !== undefined, "the server link");
  return h;
}

/** Waits for the link to close exactly once with `reason` and for the client to see the end. */
async function closed(h: Harness, reason: string): Promise<void> {
  await waitFor(() => h.closes.length > 0, `the link to close with ${reason}`);
  expect(h.closes).toEqual([reason]);
  expect(h.link.alive).toBe(false);
  await waitFor(() => h.client.destroyed, "the client socket to end");
  expect(h.clientErrors).toEqual([]);
}

async function identified(h: Harness): Promise<Envelope> {
  await writeAll(h.client, encodeFrame(say(), KEY));
  await waitFor(() => h.envelopes.length === 1, "the first frame");
  return h.envelopes[0]!;
}

describe("peer link identity", () => {
  test("the first frame names the peer, is routed, and can be answered", async () => {
    const h = await harness();
    const first = await identified(h);
    expect(h.link.peerId).toBe(PEER);
    expect(h.identified).toEqual([PEER]);
    expect(h.link.alive).toBe(true);
    expect(h.link.remoteAddress).toBe("127.0.0.1");
    const ack: Envelope = { id: randomUUID(), kind: "ack", from: SELF, to: PEER, hop: 0, replyTo: first.id };
    await h.link.send(ack);
    await waitFor(() => h.frames.length === 1, "the ack");
    expect(h.frames[0]).toMatchObject({ kind: "ack", replyTo: first.id });
    await writeAll(h.client, encodeFrame(inbox(), KEY));
    await waitFor(() => h.envelopes.length === 2, "the second frame");
    expect(h.closes).toEqual([]);
  });

  test("a from that is not a configured peer is refused with unknown_peer", async () => {
    const h = await harness();
    await writeAll(h.client, forge(say("mallory"), "mallory", SELF, OTHER_KEY));
    await closed(h, "unknown_peer");
    expect(h.envelopes).toEqual([]);
    expect(h.frames).toEqual([]);
  });

  test("a first line that is not a frame is refused with bad_frame", async () => {
    const h = await harness();
    await writeAll(h.client, Buffer.from("hello\n"));
    await closed(h, "bad_frame");
    expect(h.envelopes).toEqual([]);
  });

  test("a first frame whose from is not a peer id is refused with bad_frame", async () => {
    const h = await harness();
    await writeAll(h.client, Buffer.from("PB/1 Rea luxvtz mac body\n"));
    await closed(h, "bad_frame");
  });

  test("a first frame with a wrong MAC is refused with bad_mac", async () => {
    const h = await harness();
    await writeAll(h.client, encodeFrame(say(), OTHER_KEY));
    await closed(h, "bad_mac");
    expect(h.envelopes).toEqual([]);
    expect(h.frames).toEqual([]);
  });

  test("a first frame with hop 1 is refused as unsupported", async () => {
    const h = await harness();
    await writeAll(h.client, forge({ ...say(), hop: 1 }, PEER, SELF, KEY));
    await closed(h, "unsupported");
    expect(h.envelopes).toEqual([]);
  });

  test("sending before the first frame is refused", async () => {
    const h = await harness();
    await expect(h.link.send(say(SELF, PEER))).rejects.toMatchObject({ code: "unknown_peer" });
  });

  test("a frame addressed to another peer id is refused with bad_envelope", async () => {
    const h = await harness();
    await identified(h);
    await writeAll(h.client, forge(say(PEER, "someone"), PEER, "someone", KEY));
    await closed(h, "bad_envelope");
    expect(h.frames).toHaveLength(1);
    expect(h.frames[0]).toMatchObject({ kind: "error", error: { code: "bad_envelope" } });
    expect(h.envelopes).toHaveLength(1);
  });

  test("a frame from another peer after the handshake is refused with bad_envelope", async () => {
    const h = await harness();
    await identified(h);
    await writeAll(h.client, forge(say(OTHER), OTHER, SELF, KEY));
    await closed(h, "bad_envelope");
    expect(h.frames[0]).toMatchObject({ kind: "error", error: { code: "bad_envelope" } });
    expect(h.link.peerId).toBe(PEER);
  });

  test("a frame with a wrong MAC after the handshake is refused with bad_mac", async () => {
    const h = await harness();
    await identified(h);
    await writeAll(h.client, encodeFrame(say(), OTHER_KEY));
    await closed(h, "bad_mac");
    expect(h.frames[0]).toMatchObject({ kind: "error", error: { code: "bad_mac" } });
  });

  test("hop 1 after the handshake is refused as unsupported", async () => {
    const h = await harness();
    await identified(h);
    await writeAll(h.client, forge({ ...say(), hop: 1 }, PEER, SELF, KEY));
    await closed(h, "unsupported");
    expect(h.frames[0]).toMatchObject({ kind: "error", error: { code: "unsupported" } });
  });

  test("a failing handler is reported to the peer by code", async () => {
    const h = await harness({
      onEnvelope: async (env) => {
        if (env.kind === "inbox") throw new PeerBusError("spool_full", "full");
        if (env.kind === "say") throw new Error("not a PeerBusError");
      },
    });
    await identified(h);
    await closed(h, "internal");
    expect(h.frames[0]).toMatchObject({ kind: "error", error: { code: "internal" } });
    expect(h.logs.some((line) => line === `${PEER}: internal`)).toBe(true);
  });

  test("a refused identification is reported with the first frame's id", async () => {
    const h = await harness({
      onIdentified: async () => {
        throw new PeerBusError("rate_limited", "too many links");
      },
    });
    const frame = say();
    await writeAll(h.client, encodeFrame(frame, KEY));
    await closed(h, "rate_limited");
    expect(h.frames).toHaveLength(1);
    expect(h.frames[0]).toMatchObject({ kind: "error", replyTo: frame.id, error: { code: "rate_limited" } });
    expect(h.envelopes).toEqual([]);
  });

  test("an outbound link knows its peer and refuses a frame from another one", async () => {
    const server = createServer();
    const received: Envelope[] = [];
    const errors: string[] = [];
    let ended!: () => void;
    const done = new Promise<void>((resolve) => (ended = resolve));
    server.on("connection", (socket) => {
      const reader = new FrameReader();
      socket.on("error", () => {});
      socket.on("data", (chunk) => {
        try {
          for (const line of reader.feed(Buffer.from(chunk))) received.push(decodeFrame(line, KEY));
        } catch (error) {
          errors.push(String(error));
        }
      });
      socket.on("close", () => ended());
      socket.write(forge(say(OTHER), OTHER, SELF, KEY));
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const socket = connect({ host: "127.0.0.1", port: (server.address() as { port: number }).port });
    await once(socket, "connect");
    const closes: string[] = [];
    const link = new PeerLink({
      selfId: SELF,
      peerId: PEER,
      keyFor: () => KEY,
      socket,
      nowMs: () => 1_000,
      log: () => {},
      onEnvelope: async () => {},
      onClose: (reason) => void closes.push(reason),
      idleTimeoutMs: 2_000,
    });
    open.push({
      client: socket,
      socket,
      link,
      envelopes: [],
      frames: received,
      closes,
      logs: [],
      identified: [],
      clientErrors: errors,
      clock: { now: 1_000 },
      stop: async () => {
        link.close("test end");
        socket.destroy();
        await new Promise<void>((resolve) => server.close(() => resolve()));
      },
    });
    await done;
    expect(closes).toEqual(["bad_envelope"]);
    expect(received).toHaveLength(1);
    expect(received[0]).toMatchObject({ kind: "error", error: { code: "bad_envelope" } });
    expect(errors).toEqual([]);
  });
});

describe("peer link limits", () => {
  test("a frame longer than MAX_FRAME_BYTES destroys the link", async () => {
    const h = await harness();
    await writeAll(h.client, Buffer.alloc(MAX_FRAME_BYTES + 1, 0x41));
    await closed(h, "bad_frame");
    expect(h.socket.destroyed).toBe(true);
    expect(h.envelopes).toEqual([]);
  });

  test("a stream without a newline beyond the limit destroys the link without draining it", async () => {
    const h = await harness();
    await writeAll(h.client, Buffer.alloc(MAX_FRAME_BYTES, 0x41));
    await closed(h, "bad_frame");
    expect(h.socket.destroyed).toBe(true);
    expect(h.envelopes).toEqual([]);
    expect(h.logs.some((line) => line === "unidentified: bad_frame")).toBe(true);
  });

  test("a client that never completes a frame is closed by the idle timeout", async () => {
    const h = await harness({ idleTimeoutMs: 100 });
    const trickle = setInterval(() => void h.client.write(Buffer.from("P")), 20);
    await closed(h, "timeout");
    clearInterval(trickle);
    expect(h.envelopes).toEqual([]);
  });

  test("a link that never receives a first frame is closed by the handshake timeout", async () => {
    const h = await harness({ idleTimeoutMs: 60 });
    await closed(h, "timeout");
  });

  test("more than MAX_FRAMES_PER_MIN frames get one rate_limited error and the link closes", async () => {
    const h = await harness();
    for (let i = 0; i <= MAX_FRAMES_PER_MIN; i++) await writeAll(h.client, encodeFrame(inbox(), KEY));
    await closed(h, "rate_limited");
    expect(h.envelopes).toHaveLength(MAX_FRAMES_PER_MIN);
    expect(h.frames).toHaveLength(1);
    expect(h.frames[0]).toMatchObject({ kind: "error", error: { code: "rate_limited" } });
  });

  test("frames that left the rolling window no longer count", async () => {
    const h = await harness();
    for (let i = 0; i < MAX_FRAMES_PER_MIN; i++) await writeAll(h.client, encodeFrame(inbox(), KEY));
    await waitFor(() => h.envelopes.length === MAX_FRAMES_PER_MIN, "the first window");
    expect(h.closes).toEqual([]);
    h.clock.now += 60_001;
    await writeAll(h.client, encodeFrame(inbox(), KEY));
    await waitFor(() => h.envelopes.length === MAX_FRAMES_PER_MIN + 1, "the frame after the window");
    expect(h.closes).toEqual([]);
  });

  test("our own writes keep the idle clock alive", async () => {
    const h = await harness({ idleTimeoutMs: 120 });
    const first = await identified(h);
    for (let i = 0; i < 4; i++) {
      await tick(60);
      await h.link.send({ id: randomUUID(), kind: "ack", from: SELF, to: PEER, hop: 0, replyTo: first.id });
    }
    expect(h.closes).toEqual([]);
    expect(h.link.alive).toBe(true);
    await closed(h, "timeout");
  });
});

describe("peer link close", () => {
  test("a socket error closes the link", async () => {
    const h = await harness();
    await identified(h);
    h.socket.destroy(new Error("boom"));
    await closed(h, "socket error");
  });

  test("a peer that closes after its last frame still gets that frame handled", async () => {
    const h = await harness();
    await writeAll(h.client, encodeFrame(say(), KEY));
    h.client.end();
    await waitFor(() => h.envelopes.length === 1, "the frame sent before the half-close");
    await closed(h, "peer closed");
  });

  test("closing twice reports one reason", async () => {
    const h = await harness();
    await identified(h);
    h.link.close("first");
    h.link.close("second");
    await waitFor(() => h.client.destroyed, "the client socket to end");
    expect(h.closes).toEqual(["first"]);
  });
});

describe("peer link raw bytes", () => {
  const payload = Buffer.concat([Buffer.from("PB/1 rea luxvtz fake mac body\nraw\n"), randomBytes(64)]);

  test("raw bytes are delivered exactly and never parsed as frames", async () => {
    const raw: Buffer[] = [];
    const h = await harness({
      onEnvelope: async (env, link) => {
        if (env.kind !== "blob.ok") return;
        await link.awaitRawBytes(env.blob!.size, (chunk) => void raw.push(chunk));
      },
    });
    await identified(h);
    await writeAll(h.client, encodeFrame(blobOk(payload.byteLength), KEY));
    await writeAll(h.client, payload.subarray(0, 10));
    await writeAll(h.client, Buffer.concat([payload.subarray(10), encodeFrame({ id: randomUUID(), kind: "blob.done", from: PEER, to: SELF, hop: 0, replyTo: "req-1" }, KEY)]));
    await waitFor(() => h.envelopes.length === 3, "the frame after the blob");
    expect(Buffer.concat(raw)).toEqual(payload);
    expect(h.envelopes.map((env) => env.kind)).toEqual(["say", "blob.ok", "blob.done"]);
    expect(h.closes).toEqual([]);
  });

  test("a short stream is a protocol violation", async () => {
    let failure: unknown;
    const h = await harness({
      onEnvelope: async (env, link) => {
        if (env.kind !== "blob.ok") return;
        await link.awaitRawBytes(env.blob!.size, () => {}).catch((error: unknown) => (failure = error));
      },
    });
    await identified(h);
    await writeAll(h.client, encodeFrame(blobOk(payload.byteLength), KEY));
    await writeAll(h.client, payload.subarray(0, 5));
    h.client.end();
    await closed(h, "bad_frame");
    expect(failure).toMatchObject({ code: "bad_frame" });
  });

  test("a long stream is a protocol violation", async () => {
    const h = await harness({
      onEnvelope: async (env, link) => {
        if (env.kind !== "blob.ok") return;
        await link.awaitRawBytes(env.blob!.size, () => {});
      },
    });
    await identified(h);
    await writeAll(h.client, Buffer.concat([encodeFrame(blobOk(payload.byteLength), KEY), payload, Buffer.from("X")]));
    await closed(h, "bad_frame");
    expect(h.frames).toHaveLength(1);
    expect(h.frames[0]).toMatchObject({ kind: "error", error: { code: "bad_frame" } });
  });

  test("a blob.ok nobody takes is a protocol violation", async () => {
    const h = await harness();
    await identified(h);
    await writeAll(h.client, encodeFrame(blobOk(payload.byteLength), KEY));
    await closed(h, "bad_frame");
    expect(h.frames[0]).toMatchObject({ kind: "error", error: { code: "bad_frame" } });
  });

  test("awaitRawBytes is refused without a blob.ok", async () => {
    const h = await harness();
    await expect(h.link.awaitRawBytes(1, () => {})).rejects.toMatchObject({ code: "internal" });
  });

  test("awaitRawBytes is refused for a size other than the announced one", async () => {
    let failure: unknown;
    const h = await harness({
      onEnvelope: async (env, link) => {
        if (env.kind !== "blob.ok") return;
        await link.awaitRawBytes(env.blob!.size + 1, () => {}).catch((error: unknown) => (failure = error));
      },
    });
    await identified(h);
    await writeAll(h.client, encodeFrame(blobOk(4), KEY));
    await closed(h, "bad_frame");
    expect(failure).toMatchObject({ code: "internal" });
  });

  test("a second awaitRawBytes for the same blob.ok is refused and the stream still arrives", async () => {
    const raw: Buffer[] = [];
    let refused: unknown;
    const h = await harness({
      onEnvelope: async (env, link) => {
        if (env.kind !== "blob.ok") return;
        const stream = link.awaitRawBytes(env.blob!.size, (chunk) => void raw.push(chunk));
        await link.awaitRawBytes(env.blob!.size, () => {}).catch((error: unknown) => (refused = error));
        await stream;
      },
    });
    await identified(h);
    await writeAll(h.client, Buffer.concat([encodeFrame(blobOk(4), KEY), Buffer.from("abcd")]));
    await waitFor(() => raw.length > 0 && h.envelopes.length === 2, "the raw bytes");
    expect(Buffer.concat(raw)).toEqual(Buffer.from("abcd"));
    expect(refused).toMatchObject({ code: "internal" });
  });

  test("a handler that fails while storing a blob closes the link", async () => {
    const h = await harness({
      onEnvelope: async (env, link) => {
        if (env.kind !== "blob.ok") return;
        await link.awaitRawBytes(env.blob!.size, () => {});
        throw new Error("disk full");
      },
    });
    await identified(h);
    await writeAll(h.client, Buffer.concat([encodeFrame(blobOk(4), KEY), Buffer.from("abcd")]));
    await closed(h, "internal");
  });

  test("closing the link fails the raw stream", async () => {
    let failure: unknown;
    const h = await harness({
      onEnvelope: async (env, link) => {
        if (env.kind !== "blob.ok") return;
        await link.awaitRawBytes(env.blob!.size, () => {}).catch((error: unknown) => (failure = error));
      },
    });
    await identified(h);
    await writeAll(h.client, Buffer.concat([encodeFrame(blobOk(4), KEY), Buffer.from("ab")]));
    await waitFor(() => h.envelopes.length === 2, "the blob.ok");
    h.link.close("bye");
    await waitFor(() => h.client.destroyed, "the client socket to end");
    expect(h.closes).toEqual(["bye"]);
    expect(failure).toMatchObject({ code: "bad_frame" });
  });
});
