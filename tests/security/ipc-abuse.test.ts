import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { createConnection, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { IpcServer, generateIpcToken, type IpcServerDeps } from "../../src/daemon/ipc-server.ts";
import type { Scheduler } from "../../src/daemon/lifecycle.ts";
import type { Envelope } from "../../src/protocol/envelope.ts";
import { IPC_MAX_FRAME_BYTES } from "../../src/protocol/limits.ts";
import { encodeIpcFrame, parseFrame, type DaemonFrame, type IpcFrame } from "../../src/shared/ipc.ts";

const TOKEN = generateIpcToken();

interface Harness {
  server: IpcServer;
  path: string;
  root: string;
  logs: string[];
  marked: Array<{ ids: readonly string[]; sessionId: string }>;
  mailbox: { items: Envelope[]; scanned: number; truncated: boolean };
  /** Fires every armed delivery deadline. */
  expireDeliveries(): void;
  idleTimeoutMs: number;
}

const servers: IpcServer[] = [];
const roots: string[] = [];
const sockets: Socket[] = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.destroy();
  for (const server of servers.splice(0)) await server.close();
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

function envelope(id: string, agent?: string): Envelope {
  const env: Envelope = { id, kind: agent === undefined ? "inbox" : "say", from: "rea", to: "luxvtz", hop: 0, text: `hi ${id}` };
  if (agent !== undefined) env.agent = agent;
  return env;
}

async function harness(overrides: Partial<IpcServerDeps> = {}): Promise<Harness> {
  const root = await mkdtemp(join(tmpdir(), "peerbus-sec-ipc-"));
  roots.push(root);
  const timers: Array<{ fn: () => void; live: boolean }> = [];
  const logs: string[] = [];
  const marked: Harness["marked"] = [];
  const state: Harness = {
    server: undefined as unknown as IpcServer,
    path: "",
    root,
    logs,
    marked,
    mailbox: { items: [], scanned: 0, truncated: false },
    idleTimeoutMs: 60_000,
    expireDeliveries: () => {
      for (const job of timers.splice(0)) if (job.live) job.fn();
    },
  };
  const scheduler: Scheduler = {
    setTimeout: (fn) => {
      const job = { fn, live: true };
      timers.push(job);
      return { cancel: () => (job.live = false) };
    },
  };
  state.server = new IpcServer({
    root,
    token: TOKEN,
    self: "luxvtz",
    peers: ["rea"],
    mode: "loopback",
    platform: process.platform,
    username: "test",
    nowMs: () => 1_700_000_000_000,
    outbox: () => ({
      send: async () => "delivered" as const,
      ask: async () => ({ ok: true as const, text: "answer" }),
    }),
    mailbox: {
      undelivered: async (limit) => ({
        items: state.mailbox.items.slice(0, limit),
        scanned: state.mailbox.scanned,
        truncated: state.mailbox.truncated,
      }),
      markDelivered: async (ids, sessionId) => {
        marked.push({ ids, sessionId });
        state.mailbox.items = state.mailbox.items.filter((item) => !ids.includes(item.id));
      },
    },
    status: () => ({ listen: "127.0.0.1:9737", connections: 0, pid: 99, startedAt: 1_700_000_000_000 }),
    blobPath: async () => undefined,
    stageFile: async (path) => ({ sha256: "c".repeat(64), size: 3, name: path }),
    onConsent: () => {},
    onReply: () => {},
    onStop: () => {},
    log: (message) => logs.push(message),
    scheduler,
    idleTimeoutMs: state.idleTimeoutMs,
    deliveryTimeoutMs: 30_000,
    ...overrides,
  });
  servers.push(state.server);
  state.path = await state.server.start();
  return state;
}

interface Peer {
  socket: Socket;
  frames: DaemonFrame[];
  closed: boolean;
  write(frame: IpcFrame): void;
  raw(data: string | Buffer): void;
  /** Resolves once `count` frames have arrived. */
  waitFor(count: number): Promise<void>;
}

async function connect(path: string, hello: IpcFrame | string): Promise<Peer> {
  const socket = createConnection(path);
  sockets.push(socket);
  let seen = 0;
  let notify: () => void = () => {};
  const peer: Peer = {
    socket,
    frames: [],
    closed: false,
    write: (frame) => socket.write(encodeIpcFrame(frame)),
    raw: (data) => socket.write(data),
    waitFor: async (count) => {
      while (seen < count) {
        const next = Promise.withResolvers<void>();
        notify = next.resolve;
        await next.promise;
      }
    },
  };
  let buffered = "";
  socket.on("data", (chunk: Buffer) => {
    buffered += chunk.toString("utf8");
    for (let nl = buffered.indexOf("\n"); nl !== -1; nl = buffered.indexOf("\n")) {
      const line = buffered.slice(0, nl);
      buffered = buffered.slice(nl + 1);
      peer.frames.push(parseFrame(Buffer.from(line, "utf8")) as DaemonFrame);
      seen += 1;
      notify();
    }
  });
  socket.on("close", () => {
    peer.closed = true;
    notify();
  });
  socket.on("error", () => {});
  const opened = Promise.withResolvers<void>();
  socket.once("connect", opened.resolve);
  socket.once("error", opened.reject);
  await opened.promise;
  if (typeof hello === "string") socket.write(hello);
  else peer.write(hello);
  return peer;
}

const hello = (token = TOKEN, agent = "main", kind: "main" | "sub" = "main"): IpcFrame => ({
  t: "hello",
  token,
  agent,
  kind,
  sessionId: `session-${agent}`,
  pid: 1,
});

/** Yields to the event loop until the daemon has processed what it was sent. */
async function until(predicate: () => boolean): Promise<void> {
  while (!predicate()) await new Promise<void>((resolve) => setImmediate(resolve));
}

async function waitClosed(peer: Peer): Promise<void> {
  await until(() => peer.closed);
}

describe("ipc abuse", () => {
  test("a hello with the wrong token gets hello {ok:false,close:true} and a half-close", async () => {
    const h = await harness();
    const peer = await connect(h.path, hello(`${TOKEN}x`));
    await peer.waitFor(1);
    expect(peer.frames[0]).toEqual({ t: "hello", ok: false, close: true });
    await waitClosed(peer);
    expect(h.server.clients).toBe(0);
  });

  test("a hello with a token of the wrong length is refused without a timingSafeEqual throw", async () => {
    const h = await harness();
    for (const token of ["short", TOKEN.slice(0, TOKEN.length - 1), `${TOKEN}${"a".repeat(64)}`]) {
      const peer = await connect(h.path, hello(token));
      await peer.waitFor(1);
      expect(peer.frames[0]).toEqual({ t: "hello", ok: false, close: true });
      await waitClosed(peer);
    }
    // An empty token is not a token at all, so it never reaches the comparison.
    const empty = await connect(h.path, hello(""));
    await empty.waitFor(1);
    expect(empty.frames[0]).toMatchObject({ t: "error", code: "bad_frame" });
    await waitClosed(empty);
    expect(h.server.clients).toBe(0);
    // The daemon is still serving: a refusal is an answer, not a crash.
    const good = await connect(h.path, hello());
    await good.waitFor(1);
    expect(good.frames[0]).toMatchObject({ t: "welcome", self: "luxvtz" });
    expect(h.server.clients).toBe(1);
  });

  test("a frame before hello is rejected and the connection ends", async () => {
    const h = await harness();
    const peer = await connect(h.path, { t: "status" });
    await peer.waitFor(1);
    expect(peer.frames[0]).toMatchObject({ t: "error", code: "bad_frame", message: "hello must be the first frame" });
    await waitClosed(peer);
    expect(h.server.clients).toBe(0);
  });

  test("an oversized IPC frame destroys the connection", async () => {
    const h = await harness();
    const complete = await connect(h.path, hello());
    await complete.waitFor(1);
    complete.raw(`${"x".repeat(IPC_MAX_FRAME_BYTES + 10)}\n`);
    await waitClosed(complete);
    expect(complete.frames).toHaveLength(1);

    // An endless line that never reaches the limit is refused the moment it cannot fit.
    const endless = await connect(h.path, hello());
    await endless.waitFor(1);
    endless.raw("x".repeat(IPC_MAX_FRAME_BYTES + 10));
    await waitClosed(endless);
    expect(endless.frames).toHaveLength(1);
    expect(h.server.clients).toBe(0);
  });

  test("a __proto__ key in an IPC frame is rejected as bad_frame", async () => {
    const h = await harness();
    const peer = await connect(h.path, hello());
    await peer.waitFor(1);
    peer.raw('{"t":"say","to":"rea","text":"hi","__proto__":{"polluted":true}}\n');
    await peer.waitFor(2);
    expect(peer.frames[1]).toMatchObject({ t: "error", code: "bad_frame" });
    await waitClosed(peer);
    expect(({} as Record<string, unknown>)["polluted"]).toBeUndefined();
    expect(h.server.clients).toBe(0);
  });

  test("a duplicate key in an IPC frame is rejected as bad_frame", async () => {
    const h = await harness();
    const peer = await connect(h.path, hello());
    await peer.waitFor(1);
    peer.raw('{"t":"say","to":"rea","text":"first","text":"second"}\n');
    await peer.waitFor(2);
    expect(peer.frames[1]).toMatchObject({ t: "error", code: "bad_frame" });
    await waitClosed(peer);
    expect(h.server.clients).toBe(0);
  });

  test("a client that reports delivered for an id it was never handed changes nothing", async () => {
    const h = await harness();
    h.mailbox = { items: [envelope("a")], scanned: 1, truncated: false };
    const peer = await connect(h.path, hello());
    await peer.waitFor(1);
    peer.write({ t: "delivered", ids: ["a", "never-handed"] });
    await until(() => h.logs.includes("ipc delivered refused: id not handed to this session"));
    expect(h.marked).toEqual([]);
    // The mail is still undelivered and the next drain returns it.
    peer.write({ t: "inbox", limit: 10 });
    await peer.waitFor(2);
    const answer = peer.frames[1] as Extract<DaemonFrame, { t: "inbox.items" }>;
    expect(answer.items.map((item) => item.envelope.id)).toEqual(["a"]);
  });

  test("a client that never reads cannot make the daemon buffer the backlog, and its mail is re-dispatched", async () => {
    const h = await harness();
    const stalled = createConnection(h.path);
    sockets.push(stalled);
    const opened = Promise.withResolvers<void>();
    stalled.once("connect", opened.resolve);
    stalled.once("error", opened.reject);
    await opened.promise;
    stalled.on("error", () => {});
    stalled.write(encodeIpcFrame(hello()));
    await until(() => h.server.clients === 1);

    for (let i = 0; i < 400; i++) expect(await h.server.pushMail(envelope(`m${i}`))).toBe(true);
    expect(h.server.bufferedBytes).toBeLessThan(64 * 1024);
    expect(h.server.pendingWrites).toBeGreaterThan(0);

    // The stalled session never confirms anything, so the deadline hands its mail to the next one.
    const second = await connect(h.path, hello());
    await second.waitFor(1);
    h.expireDeliveries();
    await second.waitFor(401);
    expect(second.frames.filter((frame) => frame.t === "mail")).toHaveLength(400);
  });

  test("a socket idle past the timeout is destroyed", async () => {
    const h = await harness({ idleTimeoutMs: 40 });
    const peer = await connect(h.path, hello());
    await peer.waitFor(1);
    expect(h.server.clients).toBe(1);
    await waitClosed(peer);
    await until(() => h.server.clients === 0);
  });
});
