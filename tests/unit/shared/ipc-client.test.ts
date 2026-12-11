import { afterEach, describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { createServer, type Server, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ipcPathFor } from "../../../src/daemon/ipc-server.ts";
import { PeerBusError } from "../../../src/protocol/errors.ts";
import { IPC_MAX_FRAME_BYTES } from "../../../src/protocol/limits.ts";
import { IpcClient } from "../../../src/shared/ipc-client.ts";
import { assertIpcPath, encodeIpcFrame, parseFrame, type DaemonFrame, type IpcFrame } from "../../../src/shared/ipc.ts";

const TOKEN = "test-token-0123456789";
const UNTIL_TIMEOUT_MS = 5_000;

const roots: string[] = [];
const fakes: Fake[] = [];

afterEach(async () => {
  for (const fake of fakes.splice(0)) {
    for (const socket of fake.sockets.splice(0)) socket.destroy();
    await new Promise<void>((resolve) => fake.server.close(() => resolve()));
  }
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

async function tempRoot(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "peerbus-ipc-"));
  roots.push(root);
  // `IpcServer.start()` creates this directory before listening; a POSIX socket path needs it.
  await mkdir(join(root, "run"), { recursive: true, mode: 0o700 });
  return root;
}

interface Fake {
  path: string;
  server: Server;
  sockets: Socket[];
  received: IpcFrame[];
  send(socket: Socket, frame: IpcFrame): void;
  raw(socket: Socket, data: string): void;
  /** Resolves once `count` frames have arrived, so no test waits on wall-clock time. */
  waitFor(count: number): Promise<void>;
}

/** A scripted peer for the client: it answers nothing unless a test tells it to. */
async function fakeDaemon(onFrame: (frame: IpcFrame, socket: Socket, fake: Fake) => void): Promise<Fake> {
  const root = await tempRoot();
  const path = ipcPathFor(root, process.platform, "test");
  const state = { frames: 0 };
  const fake: Fake = {
    path,
    server: undefined as unknown as Server,
    sockets: [],
    received: [],
    send: (socket, frame) => socket.write(encodeIpcFrame(frame)),
    raw: (socket, data) => socket.write(data),
    waitFor: async (count) => {
      const deadline = Date.now() + UNTIL_TIMEOUT_MS;
      while (state.frames < count) {
        if (Date.now() > deadline) {
          throw new Error(`until: condition not met after ${UNTIL_TIMEOUT_MS}ms — the daemon received ${count} frame(s) (received=${state.frames})`);
        }
        await new Promise<void>((resolve) => setImmediate(resolve));
      }
    },
  };
  const server = createServer((socket) => {
    fake.sockets.push(socket);
    let buffered = "";
    socket.on("data", (chunk: Buffer) => {
      buffered += chunk.toString("utf8");
      for (let nl = buffered.indexOf("\n"); nl !== -1; nl = buffered.indexOf("\n")) {
        const line = buffered.slice(0, nl);
        buffered = buffered.slice(nl + 1);
        const frame = parseFrame(Buffer.from(line, "utf8"));
        fake.received.push(frame);
        state.frames += 1;
        onFrame(frame, socket, fake);
      }
    });
    socket.on("error", () => {});
  });
  fake.server = server;
  fakes.push(fake);
  await new Promise<void>((resolve) => server.listen(path, () => resolve()));
  return fake;
}

/** The socket the fake received the `hello` on. */
function helloSocket(fake: Fake): Socket {
  const socket = fake.sockets[0];
  if (socket === undefined) throw new Error("the client has not connected");
  return socket;
}

/** Attaches handlers at once: a rejection observed later is reported by Bun as unhandled. */
function settled<T>(promise: Promise<T>): Promise<T | PeerBusError> {
  return promise.then(
    (value) => value,
    (err: unknown) => (err instanceof PeerBusError ? err : new PeerBusError("internal", String(err))),
  );
}

function identity(): { agent: string; kind: "main" | "sub"; sessionId: string; pid: number } {
  return { agent: "main", kind: "main", sessionId: "s1", pid: 4242 };
}

const WELCOME: DaemonFrame = { t: "welcome", self: "luxvtz", peers: ["rea"], mode: "loopback" };

describe("parseFrame", () => {
  test("round-trips every frame it is meant to accept", () => {
    const frames: IpcFrame[] = [
      { t: "hello", token: "tok", agent: "main", kind: "sub", sessionId: "s", pid: 1 },
      { t: "hello", ok: false, close: true },
      { t: "say", to: "rea", text: "hi" },
      { t: "ask", id: "a", to: "rea", text: "q", maxTokens: 10, timeoutMs: 1000 },
      { t: "inbox", limit: 5 },
      { t: "pull", id: "p", limit: 5 },
      { t: "stop" },
      { t: "delivered", ids: ["x", "y"] },
      { t: "status" },
      { t: "consent", id: "c", allow: true },
      { t: "welcome", self: "luxvtz", peers: ["rea"], mode: "tailnet" },
      { t: "ask.in", id: "i", from: "rea", node: "n", maxTokens: 8, consentRequired: true, questionSha256: "a".repeat(64), question: "why?" },
      { t: "reply", id: "r", ok: false, code: "timeout" },
      { t: "reply", id: "r", ok: true, outcome: "duplicate" },
      { t: "inbox.items", id: "i", items: [], scanned: 0, truncated: false, skipped: [] },
      { t: "error", id: "e", code: "internal", message: "boom" },
      { t: "mail", envelope: { id: "m", kind: "say", from: "rea", to: "luxvtz", agent: "main", text: "hi", hop: 0 } },
    ];
    for (const frame of frames) {
      expect(parseFrame(encodeIpcFrame(frame).subarray(0, -1))).toEqual(frame);
    }
    const status: IpcFrame = {
      t: "status",
      self: "luxvtz",
      peers: [],
      mode: "loopback",
      listen: "127.0.0.1:1",
      connections: 0,
      clients: 1,
      pid: 2,
      startedAt: 3,
    };
    expect(parseFrame(encodeIpcFrame(status).subarray(0, -1))).toEqual(status);
    const pulled: IpcFrame = { t: "pull", limit: 5 };
    expect(parseFrame(encodeIpcFrame(pulled).subarray(0, -1))).toEqual(pulled);
  });

  test("rejects __proto__, duplicate keys, unknown fields and unknown tags", () => {
    const cases = [
      '{"t":"say","to":"rea","text":"hi","__proto__":{"x":1}}',
      '{"t":"say","to":"rea","text":"hi","text":"again"}',
      '{"t":"say","to":"rea","text":"hi","extra":1}',
      '{"t":"nope"}',
      '{"t":"say","to":"REA","text":"hi"}',
      '{"t":"say","to":"rea"}',
      '{"t":"say","to":"rea","text":"hi","constructor":1}',
      '{"t":"hello","token":"t","agent":"a","kind":"root","sessionId":"s","pid":1}',
      '{"t":"hello","token":"t","agent":"a","kind":"main","sessionId":"s","pid":-1}',
      '{"t":"hello","ok":true,"close":"yes"}',
      '{"t":"inbox","limit":0}',
      '{"t":"inbox","limit":1,"id":""}',
      '{"t":"ask","to":"rea","text":"q","maxTokens":0}',
      '{"t":"ask","to":"rea","text":"q","timeoutMs":10}',
      '{"t":"consent","id":"c","allow":"yes"}',
      '{"t":"reply","id":"r","ok":true,"code":"not_a_code"}',
      '{"t":"reply","id":"r","ok":true,"outcome":"maybe"}',
      `{"t":"ask.in","id":"i","from":"rea","node":"n","maxTokens":1,"consentRequired":false,"questionSha256":"zz"}`,
      `{"t":"ask.in","id":"i","from":"REA","node":"n","maxTokens":1,"consentRequired":false,"questionSha256":"${"a".repeat(64)}","question":"q"}`,
      '{"t":"mail","envelope":{"id":"m","kind":"say","from":"rea","to":"luxvtz","hop":1}}',
      '{"t":"mail","envelope":{"id":"m","kind":"inbox","from":"rea","to":"luxvtz","agent":"main","hop":0}}',
      '{"t":"mail","envelope":{"id":"m","kind":"say","from":"rea","to":"luxvtz","agent":"main","hop":0},"blobPath":1}',
      '{"t":"mail","envelope":"x"}',
      '{"t":"inbox.items","items":{},"scanned":0,"truncated":false}',
      '{"t":"inbox.items","items":[{"envelope":{"id":"m","kind":"say","from":"rea","to":"luxvtz","agent":"main","hop":0},"other":1}],"scanned":0,"truncated":false}',
      '{"t":"inbox.items","items":[{"envelope":{"id":"m","kind":"say","from":"rea","to":"luxvtz","agent":"main","hop":0},"blobPath":7}],"scanned":0,"truncated":false}',
      '{"t":"inbox.items","items":["x"],"scanned":0,"truncated":false}',
      '{"t":"welcome","self":"a","peers":[],"mode":"other"}',
      '{"t":"welcome","self":"a","peers":[1],"mode":"loopback"}',
      '{"t":"status","self":"a","peers":[],"mode":"loopback","listen":"x","connections":-1,"clients":0,"pid":1,"startedAt":0}',
      '{"t":"error","code":"internal"}',
      "[]",
      '"text"',
      "{",
      "not json",
      `{"t":"say","to":"rea","text":${JSON.stringify("x".repeat(IPC_MAX_FRAME_BYTES))}}`,
    ];
    for (const source of cases) {
      expect(() => parseFrame(Buffer.from(source, "utf8"))).toThrow(PeerBusError);
    }
    expect(() => parseFrame(Buffer.from(`{"t":"say","to":"rea","text":"${"x".repeat(IPC_MAX_FRAME_BYTES)}"}`, "utf8"))).toThrow(
      "ipc frame too large",
    );
    const deep = `${'{"t":"mail","envelope":'.repeat(40)}1${"}".repeat(40)}`;
    expect(() => parseFrame(Buffer.from(deep, "utf8"))).toThrow("json too deep");
  });

  test("the ipc path form is enforced per platform", () => {
    expect(() => assertIpcPath("/run/peerbus.sock", "linux")).not.toThrow();
    expect(() => assertIpcPath("\\\\.\\pipe\\peerbus-a-b", "win32")).not.toThrow();
    expect(() => assertIpcPath("\\\\.\\pipe\\peerbus-a-b", "linux")).toThrow(PeerBusError);
    expect(() => assertIpcPath("//./pipe/peerbus-a-b", "win32")).toThrow(PeerBusError);
    expect(() => assertIpcPath("/tmp/peerbus-a-b", "win32")).toThrow(PeerBusError);
  });
});

describe("IpcClient", () => {
  test("hello first, then requests are answered by id and pushes reach the handler", async () => {
    const daemon = await fakeDaemon((frame, socket, fake) => {
      if (frame.t === "hello") fake.send(socket, WELCOME);
      if (frame.t === "status") fake.send(socket, { t: "reply", id: frame.id ?? "none", ok: true, text: "pong" });
    });
    const client = new IpcClient(daemon.path, TOKEN, identity());
    const pushed: DaemonFrame[] = [];
    client.onFrame((frame) => pushed.push(frame));
    await expect(client.connect()).resolves.toEqual(WELCOME);
    expect(daemon.received[0]).toEqual({ t: "hello", token: TOKEN, ...identity() });

    const answer = client.request({ t: "status" }, 2_000);
    const socket = helloSocket(daemon);
    daemon.send(socket, { t: "mail", envelope: { id: "m", kind: "say", from: "rea", to: "luxvtz", agent: "main", hop: 0 } });
    daemon.send(socket, { t: "ask.in", id: "i", from: "rea", node: "n", maxTokens: 4, consentRequired: false, questionSha256: "b".repeat(64), question: "why?" });
    // An answer to nothing and a second hello are ignored rather than delivered.
    daemon.send(socket, { t: "reply", id: "unknown", ok: true });
    daemon.send(socket, { t: "hello", ok: true });
    await expect(answer).resolves.toEqual({ t: "reply", id: expect.any(String), ok: true, text: "pong" });
    expect(pushed.map((frame) => frame.t)).toEqual(["mail", "ask.in"]);

    const delivered = daemon.waitFor(3);
    client.send({ t: "delivered", ids: ["m"] });
    await delivered;
    client.close();
  });

  test("a refused hello rejects the connection", async () => {
    const daemon = await fakeDaemon((frame, socket, fake) => {
      if (frame.t === "hello") fake.send(socket, { t: "hello", ok: false, close: true });
    });
    const client = new IpcClient(daemon.path, TOKEN, identity());
    expect(await settled(client.connect())).toMatchObject({ code: "peer_identity_mismatch" });
  });

  test("nothing is sent before the welcome", async () => {
    const daemon = await fakeDaemon(() => {});
    const client = new IpcClient(daemon.path, TOKEN, identity());
    const connecting = settled(client.connect());
    expect(() => client.send({ t: "delivered", ids: [] })).toThrow("not connected");
    expect(await settled(client.request({ t: "status" }, 50))).toMatchObject({ code: "internal" });
    await daemon.waitFor(1);
    daemon.send(helloSocket(daemon), WELCOME);
    await connecting;
    expect(daemon.received).toHaveLength(1);
    client.close();
  });

  test("a frame pushed before the welcome, a malformed frame and an oversized frame end the connection", async () => {
    const daemon = await fakeDaemon(() => {});
    const client = new IpcClient(daemon.path, TOKEN, identity());
    const connecting = settled(client.connect());
    await daemon.waitFor(1);
    daemon.send(helloSocket(daemon), { t: "mail", envelope: { id: "m", kind: "say", from: "rea", to: "luxvtz", agent: "main", hop: 0 } });
    expect(await connecting).toMatchObject({ code: "internal" });

    const second = await fakeDaemon((frame, socket, fake) => {
      if (frame.t === "hello") fake.raw(socket, '{"t":"welcome","self":\n');
    });
    expect(await settled(new IpcClient(second.path, TOKEN, identity()).connect())).toMatchObject({ code: "internal" });

    const third = await fakeDaemon((frame, socket, fake) => {
      // No newline: the reader must give up as soon as the buffer cannot fit a frame.
      if (frame.t === "hello") fake.raw(socket, "x".repeat(IPC_MAX_FRAME_BYTES + 10));
    });
    expect(await settled(new IpcClient(third.path, TOKEN, identity()).connect())).toMatchObject({ code: "internal" });
  });

  test("pending requests fail on timeout, on socket failure and on close", async () => {
    const daemon = await fakeDaemon((frame, socket, fake) => {
      if (frame.t === "hello") fake.send(socket, WELCOME);
    });
    const client = new IpcClient(daemon.path, TOKEN, identity());
    await client.connect();
    expect(await settled(client.request({ t: "inbox", limit: 1 }, 20))).toMatchObject({ code: "timeout" });

    const pending = settled(client.request({ t: "status" }, 5_000));
    client.close();
    expect(await pending).toMatchObject({ code: "internal" });

    const dropped = await fakeDaemon((frame, socket, fake) => {
      if (frame.t === "hello") fake.send(socket, WELCOME);
      if (frame.t === "status") socket.destroy();
    });
    const other = new IpcClient(dropped.path, TOKEN, identity());
    await other.connect();
    expect(await settled(other.request({ t: "status" }, 5_000))).toMatchObject({ code: "internal" });

    const missing = new IpcClient(join(await tempRoot(), "no-such.sock"), TOKEN, identity());
    expect(await settled(missing.connect())).toMatchObject({ code: "internal" });
  });

  test("a socket that dies after the welcome reports the drop and refuses later frames", async () => {
    const daemon = await fakeDaemon((frame, socket, fake) => {
      if (frame.t === "hello") fake.send(socket, WELCOME);
    });
    const client = new IpcClient(daemon.path, TOKEN, identity());
    let drops = 0;
    client.onClose(() => (drops += 1));
    await client.connect();

    const pending = settled(client.request({ t: "status" }, 5_000));
    helloSocket(daemon).destroy();
    // It rejects at once with the dropped-connection error, not by timeout.
    // Which socket event fires first is platform-dependent (ECONNRESET `error` on Linux, `close` on Windows); the wrapper's DROPPED pattern matches both.
    expect(await pending).toMatchObject({
      code: "internal",
      detail: expect.stringMatching(/^ipc (socket error|connection closed)$/),
    });
    expect(drops).toBe(1);
    expect(() => client.send({ t: "delivered", ids: ["m"] })).toThrow("not connected");
    expect(await settled(client.request({ t: "status" }, 50))).toMatchObject({ code: "internal", detail: "not connected" });
    client.close();
    // A deliberate close is not a drop, and one socket death is reported once.
    expect(drops).toBe(1);
  });

  test("a deliberate close reports no drop", async () => {
    const daemon = await fakeDaemon((frame, socket, fake) => {
      if (frame.t === "hello") fake.send(socket, WELCOME);
    });
    const client = new IpcClient(daemon.path, TOKEN, identity());
    let drops = 0;
    client.onClose(() => (drops += 1));
    await client.connect();
    // Await the socket's own close event: the wrapper must not mistake a deliberate close for a drop.
    const { promise: closed, resolve } = Promise.withResolvers<void>();
    helloSocket(daemon).once("close", () => resolve());
    client.close();
    await closed;
    expect(drops).toBe(0);
  });

  test("an empty token still produces a well-formed hello", async () => {
    const daemon = await fakeDaemon((frame, socket, fake) => {
      if (frame.t === "hello") fake.send(socket, WELCOME);
    });
    await new IpcClient(daemon.path, "", identity()).connect();
    expect(daemon.received[0]).toMatchObject({ t: "hello", token: "0".repeat(43) });
  });
});
