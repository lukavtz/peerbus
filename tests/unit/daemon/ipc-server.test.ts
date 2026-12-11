import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm, stat } from "node:fs/promises";
import { createConnection, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { IpcServer, generateIpcToken, ipcPathFor, type IpcServerDeps } from "../../../src/daemon/ipc-server.ts";
import type { Scheduler } from "../../../src/daemon/lifecycle.ts";
import type { Envelope } from "../../../src/protocol/envelope.ts";
import { PeerBusError, type PeerBusCode } from "../../../src/protocol/errors.ts";
import { IPC_MAX_FRAME_BYTES } from "../../../src/protocol/limits.ts";
import { encodeIpcFrame, parseFrame, type DaemonFrame, type IpcFrame } from "../../../src/shared/ipc.ts";

const TOKEN = generateIpcToken();
const UNTIL_TIMEOUT_MS = 5_000;

interface Harness {
  server: IpcServer;
  path: string;
  root: string;
  sent: Array<{ peerId: string; env: Envelope; waitMs: number }>;
  asked: Array<{ peerId: string; env: Envelope; timeoutMs: number }>;
  marked: Array<{ ids: readonly string[]; sessionId: string }>;
  consents: Array<{ id: string; allow: boolean }>;
  replies: Array<{ id: string; ok: boolean; text: string | undefined; code: PeerBusCode | undefined }>;
  stops: number;
  logs: string[];
  mailbox: { items: Envelope[]; scanned: number; truncated: boolean };
  outcome: "delivered" | "duplicate" | "pending" | "rejected";
  askResult: { ok: true; text: string } | { ok: false; code: PeerBusCode };
  askError: Error | undefined;
  sendError: Error | undefined;
  /** Holds the outbox `send` until `releaseSend()` is called. */
  gateSend: boolean;
  releaseSend(): void;
  blobs: Set<string>;
  /** Fires every armed delivery deadline, newest last. */
  expireDeliveries(): void;
  timers: Array<{ fn: () => void; ms: number; live: boolean }>;
  idleTimeoutMs: number;
}

const servers: IpcServer[] = [];
const roots: string[] = [];

afterEach(async () => {
  for (const server of servers.splice(0)) await server.close();
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

function envelope(id: string, agent?: string): Envelope {
  const env: Envelope = { id, kind: agent === undefined ? "inbox" : "say", from: "rea", to: "luxvtz", hop: 0, text: `hi ${id}` };
  if (agent !== undefined) env.agent = agent;
  return env;
}

const waiters: Array<() => void> = [];

async function harness(overrides: Partial<IpcServerDeps> = {}): Promise<Harness> {
  const root = await mkdtemp(join(tmpdir(), "peerbus-ipcsrv-"));
  roots.push(root);
  const state: Harness = {
    server: undefined as unknown as IpcServer,
    path: "",
    root,
    sent: [],
    asked: [],
    marked: [],
    consents: [],
    replies: [],
    stops: 0,
    logs: [],
    mailbox: { items: [], scanned: 0, truncated: false },
    outcome: "delivered",
    askResult: { ok: true, text: "answer" },
    askError: undefined,
    sendError: undefined,
    gateSend: false,
    releaseSend: () => {
      state.sendError = undefined;
      state.gateSend = false;
      for (const resume of waiters.splice(0)) resume();
    },
    blobs: new Set(),
    timers: [],
    idleTimeoutMs: 60_000,
    expireDeliveries: () => {
      for (const job of state.timers.splice(0)) if (job.live) job.fn();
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
      send: async (peerId, env, waitMs) => {
        state.sent.push({ peerId, env, waitMs });
        if (state.gateSend) await new Promise<void>((resolve) => waiters.push(resolve));
        if (state.sendError !== undefined) throw state.sendError;
        return state.outcome;
      },
      ask: async (peerId, env, timeoutMs) => {
        state.asked.push({ peerId, env, timeoutMs });
        if (state.askError !== undefined) throw state.askError;
        return state.askResult;
      },
    }),
    mailbox: {
      undelivered: async (limit) => ({
        items: state.mailbox.items.slice(0, limit),
        scanned: state.mailbox.scanned,
        truncated: state.mailbox.truncated,
      }),
      markDelivered: async (ids, sessionId) => {
        state.marked.push({ ids, sessionId });
        state.mailbox.items = state.mailbox.items.filter((item) => !ids.includes(item.id));
      },
    },
    status: () => ({ listen: "127.0.0.1:9737", connections: 2, pid: 99, startedAt: 1_700_000_000_000 }),
    blobPath: async (sha256) => (state.blobs.has(sha256) ? join(root, "blobs", sha256) : undefined),
    stageFile: async (path) => ({ sha256: "c".repeat(64), size: 3, name: path }),
    onConsent: (id, allow) => state.consents.push({ id, allow }),
    onReply: (id, ok, text, code) => state.replies.push({ id, ok, text, code }),
    onStop: () => {
      state.stops += 1;
    },
    log: (message) => state.logs.push(message),
    scheduler: {
      setTimeout: (fn, ms) => {
        const job = { fn, ms, live: true };
        state.timers.push(job);
        return {
          cancel: () => {
            job.live = false;
          },
        };
      },
    },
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
  frames: IpcFrame[];
  closed: boolean;
  write(frame: IpcFrame): void;
  raw(data: string): void;
  /** Resolves once `count` frames have arrived. */
  waitFor(count: number): Promise<void>;
}

const peers: Peer[] = [];

afterEach(() => {
  for (const peer of peers.splice(0)) peer.socket.destroy();
});

async function connect(path: string, hello: IpcFrame | string): Promise<Peer> {
  const socket = createConnection(path);
  const state = { frames: 0 };
  const peer: Peer = {
    socket,
    frames: [],
    closed: false,
    write: (frame) => socket.write(encodeIpcFrame(frame)),
    raw: (data) => socket.write(data),
    waitFor: async (count) => {
      await until(
        () => state.frames >= count,
        `the session received ${count} frame(s)`,
        () => `received=${state.frames}, tags=${peer.frames.map((frame) => frame.t).join(",")}`,
      );
    },
  };
  peers.push(peer);
  let buffered = "";
  socket.on("data", (chunk: Buffer) => {
    buffered += chunk.toString("utf8");
    for (let nl = buffered.indexOf("\n"); nl !== -1; nl = buffered.indexOf("\n")) {
      const line = buffered.slice(0, nl);
      buffered = buffered.slice(nl + 1);
      peer.frames.push(parseFrame(Buffer.from(line, "utf8")));
      state.frames += 1;
    }
  });
  socket.on("close", () => {
    peer.closed = true;
  });
  socket.on("error", () => {});
  await new Promise<void>((resolve, reject) => {
    socket.once("connect", resolve);
    socket.once("error", reject);
  });
  if (typeof hello === "string") socket.write(hello);
  else peer.write(hello);
  return peer;
}

const hello = (agent: string, kind: "main" | "sub", token = TOKEN): IpcFrame => ({
  t: "hello",
  token,
  agent,
  kind,
  sessionId: `session-${agent}`,
  pid: 1,
});

describe("ipcPathFor", () => {
  test("names a pipe on Windows and a socket file elsewhere", () => {
    expect(ipcPathFor("/root", "linux", "me")).toBe(join("/root", "run", "ipc.sock"));
    const pipe = ipcPathFor("C:\\root", "win32", "me");
    expect(pipe.startsWith("\\\\.\\pipe\\peerbus-me-")).toBe(true);
    expect(pipe).toMatch(/^\\\\\.\\pipe\\peerbus-me-[0-9a-f]{8}$/);
    expect(ipcPathFor("C:\\root", "win32", "me")).not.toBe(pipe);
  });
});

describe("IpcServer", () => {
  test("valid hello gets a welcome; the socket is private on POSIX", async () => {
    const h = await harness();
    const peer = await connect(h.path, hello("main", "main"));
    await peer.waitFor(1);
    expect(peer.frames[0]).toEqual({ t: "welcome", self: "luxvtz", peers: ["rea"], mode: "loopback" });
    expect(h.server.clients).toBe(1);
    expect(h.server.token).toBe(TOKEN);
    if (process.platform !== "win32") {
      expect((await stat(h.path)).mode & 0o777).toBe(0o600);
      expect((await stat(join(h.root, "run"))).mode & 0o777).toBe(0o700);
    }
  });

  test("a bad token gets {ok:false,close:true} and a half-close", async () => {
    const h = await harness();
    const peer = await connect(h.path, hello("main", "main", `${TOKEN}x`));
    await peer.waitFor(1);
    expect(peer.frames[0]).toEqual({ t: "hello", ok: false, close: true });
    await waitClosed(peer, "the bad token was half-closed");
    expect(h.server.clients).toBe(0);

    const short = await connect(h.path, hello("main", "main", "short"));
    await short.waitFor(1);
    expect(short.frames[0]).toEqual({ t: "hello", ok: false, close: true });
  });

  test("no frame is accepted before hello", async () => {
    const h = await harness();
    const peer = await connect(h.path, { t: "status" });
    await peer.waitFor(1);
    expect(peer.frames[0]).toMatchObject({ t: "error", code: "bad_frame" });
    await waitClosed(peer, "a frame before hello was refused");

    const second = await connect(h.path, hello("main", "main"));
    await second.waitFor(1);
    second.write(hello("main", "main"));
    await second.waitFor(2);
    expect(second.frames[1]).toMatchObject({ t: "error", code: "bad_frame" });

    const third = await connect(h.path, { t: "hello", ok: true });
    await third.waitFor(1);
    expect(third.frames[0]).toMatchObject({ t: "error", code: "bad_frame" });
  });

  test("an oversized or malformed frame destroys the connection", async () => {
    const h = await harness();
    const big = await connect(h.path, hello("main", "main"));
    await big.waitFor(1);
    big.raw(`${"x".repeat(IPC_MAX_FRAME_BYTES + 10)}\n`);
    await waitClosed(big, "the oversized frame closed the socket");

    const endless = await connect(h.path, hello("main", "main"));
    await endless.waitFor(1);
    endless.raw("x".repeat(IPC_MAX_FRAME_BYTES + 10));
    await waitClosed(endless, "the endless frame closed the socket");

    const malformed = await connect(h.path, hello("main", "main"));
    await malformed.waitFor(1);
    malformed.raw('{"t":"say","to":"rea","text":"hi","__proto__":1}\n');
    await malformed.waitFor(2);
    expect(malformed.frames[1]).toMatchObject({ t: "error", code: "bad_frame" });
    await waitClosed(malformed, "the malformed frame closed the socket");

    const daemonFrame = await connect(h.path, hello("main", "main"));
    await daemonFrame.waitFor(1);
    daemonFrame.write({ t: "welcome", self: "x", peers: [], mode: "loopback" });
    await daemonFrame.waitFor(2);
    expect(daemonFrame.frames[1]).toMatchObject({ t: "error", code: "bad_frame" });
  });

  test("say reaches the outbox and the reply carries the outcome", async () => {
    const h = await harness();
    const peer = await connect(h.path, hello("main", "main"));
    await peer.waitFor(1);
    peer.write({ t: "say", id: "r1", to: "rea", agent: "main", text: "hello", file: "/tmp/a.txt" });
    await peer.waitFor(2);
    expect(h.sent).toHaveLength(1);
    expect(h.sent[0]?.peerId).toBe("rea");
    expect(h.sent[0]?.waitMs).toBe(10_000);
    expect(h.sent[0]?.env).toMatchObject({ kind: "say", from: "luxvtz", to: "rea", agent: "main", text: "hello" });
    expect(h.sent[0]?.env.blob).toEqual({ sha256: "c".repeat(64), size: 3, name: "/tmp/a.txt" });
    expect(peer.frames[1]).toEqual({ t: "reply", id: "r1", ok: true, outcome: "delivered" });

    // No agent names nobody: the envelope is an inbox one, never a wake for a guessed recipient.
    peer.write({ t: "say", id: "r2", to: "rea", text: "unaddressed" });
    await peer.waitFor(3);
    expect(h.sent[1]?.env).toEqual({ id: expect.any(String), kind: "inbox", from: "luxvtz", to: "rea", hop: 0, text: "unaddressed" });
    expect(peer.frames[2]).toEqual({ t: "reply", id: "r2", ok: true, outcome: "delivered" });

    h.outcome = "rejected";
    peer.write({ t: "say", to: "rea", text: "again" });
    await peer.waitFor(4);
    expect(peer.frames[3]).toMatchObject({ t: "reply", ok: false, outcome: "rejected" });

    h.sendError = new PeerBusError("spool_full", "spool full");
    peer.write({ t: "say", to: "rea", text: "boom" });
    await peer.waitFor(5);
    expect(peer.frames[4]).toMatchObject({ t: "reply", ok: false, code: "spool_full" });

    h.sendError = new Error("plain");
    peer.write({ t: "say", to: "rea", text: "boom" });
    await peer.waitFor(6);
    expect(peer.frames[5]).toMatchObject({ t: "reply", ok: false, code: "internal" });
    expect(h.logs).toContain("ipc request failed: internal");
  });

  test("ask reaches the outbox and returns the answer or the code", async () => {
    const h = await harness();
    const peer = await connect(h.path, hello("main", "main"));
    await peer.waitFor(1);
    peer.write({ t: "ask", id: "q1", to: "rea", text: "why?", maxTokens: 64, timeoutMs: 2_000 });
    await peer.waitFor(2);
    expect(h.asked[0]?.env.ask).toEqual({ maxTokens: 64, maxContextBytes: 1_048_576, timeoutMs: 2_000 });
    expect(h.asked[0]?.timeoutMs).toBe(2_000);
    expect(peer.frames[1]).toEqual({ t: "reply", id: "q1", ok: true, text: "answer" });

    h.askResult = { ok: false, code: "consent_denied" };
    peer.write({ t: "ask", to: "rea", text: "why?" });
    await peer.waitFor(3);
    expect(h.asked[1]?.env.ask).toEqual({ maxTokens: 4_096, maxContextBytes: 1_048_576, timeoutMs: 120_000 });
    expect(peer.frames[2]).toMatchObject({ t: "reply", ok: false, code: "consent_denied" });

    h.askError = new PeerBusError("timeout", "no answer");
    peer.write({ t: "ask", to: "rea", text: "why?" });
    await peer.waitFor(4);
    expect(peer.frames[3]).toMatchObject({ t: "reply", ok: false, code: "timeout" });
  });

  test("inbox returns items, scanned and truncated, and delivered removes them", async () => {
    const h = await harness();
    h.mailbox = { items: [envelope("a", "main"), envelope("b"), envelope("c", "worker")], scanned: 7, truncated: true };
    h.blobs.add("d".repeat(64));
    h.mailbox.items[0]!.blob = { sha256: "d".repeat(64), size: 1, name: "n" };
    const peer = await connect(h.path, hello("main", "main"));
    await peer.waitFor(1);
    peer.write({ t: "inbox", id: "i1", limit: 10 });
    await peer.waitFor(2);
    expect(peer.frames[1]).toMatchObject({ t: "inbox.items", id: "i1", scanned: 7, truncated: true });
    const items = (peer.frames[1] as Extract<IpcFrame, { t: "inbox.items" }>).items;
    expect(items.map((item) => item.envelope.id)).toEqual(["a", "b"]);
    expect(items[0]?.blobPath).toBe(join(h.root, "blobs", "d".repeat(64)));
    expect(items[1]?.blobPath).toBeUndefined();

    peer.write({ t: "delivered", ids: ["a", "b"] });
    await until(
      () => h.marked.length > 0,
      "the drained mail was marked delivered",
      () => `marked=${JSON.stringify(h.marked)}`,
    );
    expect(h.marked[0]).toEqual({ ids: ["a", "b"], sessionId: "session-main" });

    // The daemon, not the extension, decides who may read what.
    const sub = await connect(h.path, hello("worker", "sub"));
    await sub.waitFor(1);
    sub.write({ t: "inbox", limit: 10 });
    await sub.waitFor(2);
    const subItems = (sub.frames[1] as Extract<IpcFrame, { t: "inbox.items" }>).items;
    expect(subItems.map((item) => item.envelope.id)).toEqual(["c"]);
  });

  test("a client that is not the addressee sees the mail as skipped, not as an empty spool", async () => {
    const h = await harness();
    h.mailbox = { items: [envelope("a", "main")], scanned: 1, truncated: false };
    const cli = await connect(h.path, hello("cli", "main"));
    await cli.waitFor(1);
    cli.write({ t: "inbox", id: "i1", limit: 10 });
    await cli.waitFor(2);
    expect(cli.frames[1]).toMatchObject({
      t: "inbox.items",
      id: "i1",
      items: [],
      scanned: 1,
      truncated: false,
      skipped: [{ id: "a", agent: "main" }],
    });
    // Only ids and agent names travel: never the envelope text or a blob path.
    expect(JSON.stringify(cli.frames[1])).not.toContain("hi a");

    // The skipped envelope was never handed over, so this client cannot consume it.
    cli.write({ t: "delivered", ids: ["a"] });
    await until(
      () => h.logs.includes("ipc delivered refused: id not handed to this session"),
      "the foreign `delivered` was refused",
    );
    expect(h.marked).toHaveLength(0);
    expect(h.mailbox.items.map((item) => item.id)).toEqual(["a"]);

    // An empty journal is unambiguous: nothing scanned, nothing skipped.
    h.mailbox = { items: [], scanned: 0, truncated: false };
    cli.write({ t: "inbox", id: "i2", limit: 10 });
    await cli.waitFor(3);
    expect(cli.frames[2]).toMatchObject({ items: [], scanned: 0, skipped: [] });

    // The addressee still gets its own mail in `items` and may mark exactly that delivered.
    h.mailbox = { items: [envelope("a", "main")], scanned: 1, truncated: false };
    const main = await connect(h.path, hello("main", "main"));
    await main.waitFor(1);
    main.write({ t: "inbox", id: "i3", limit: 10 });
    await main.waitFor(2);
    expect(main.frames[1]).toMatchObject({ items: [{ envelope: { id: "a" } }], skipped: [] });
    main.write({ t: "delivered", ids: ["a"] });
    await until(() => h.marked.length === 1, "the addressee marked its envelope delivered");
    expect(h.marked[0]).toEqual({ ids: ["a"], sessionId: "session-main" });
    expect(h.mailbox.items).toHaveLength(0);
  });

  test("an envelope already handed to a live session is skipped for everyone else", async () => {
    const h = await harness();
    h.mailbox = { items: [envelope("m1", "main")], scanned: 1, truncated: false };
    const first = await connect(h.path, hello("main", "main"));
    await first.waitFor(1);
    const second = await connect(h.path, hello("main", "main"));
    await second.waitFor(1);
    expect(await h.server.pushMail(envelope("m1", "main"))).toBe(true);
    await first.waitFor(2);

    // The drain must not hand a second copy to the other session, and says why it did not.
    second.write({ t: "inbox", id: "i1", limit: 10 });
    await second.waitFor(2);
    expect(second.frames[1]).toMatchObject({ items: [], scanned: 1, skipped: [{ id: "m1", agent: "main" }] });
    second.write({ t: "delivered", ids: ["m1"] });
    await until(
      () => h.logs.includes("ipc delivered refused: id not handed to this session"),
      "the second session's `delivered` was refused",
    );
    expect(h.marked).toHaveLength(0);
  });

  test("status answers any client and reports the live client count", async () => {
    const h = await harness();
    const peer = await connect(h.path, hello("main", "main"));
    await peer.waitFor(1);
    peer.write({ t: "status", id: "s1" });
    await peer.waitFor(2);
    expect(peer.frames[1]).toEqual({
      t: "status",
      id: "s1",
      self: "luxvtz",
      peers: ["rea"],
      mode: "loopback",
      listen: "127.0.0.1:9737",
      connections: 2,
      clients: 1,
      pid: 99,
      startedAt: 1_700_000_000_000,
    });
    peer.write({ t: "status" });
    await peer.waitFor(3);
    expect((peer.frames[2] as Extract<IpcFrame, { t: "status" }>).id).toBeUndefined();
  });

  test("consent, reply and stop are routed to the daemon", async () => {
    const h = await harness();
    const peer = await connect(h.path, hello("main", "main"));
    await peer.waitFor(1);
    peer.write({ t: "consent", id: "c1", allow: true });
    peer.write({ t: "reply", id: "r1", ok: true, text: "done" });
    peer.write({ t: "stop", id: "x1" });
    await peer.waitFor(2);
    await until(
      () => h.stops > 0,
      "the stop frame reached the daemon",
      () => `stops=${h.stops}`,
    );
    expect(h.consents).toEqual([{ id: "c1", allow: true }]);
    expect(h.replies).toEqual([{ id: "r1", ok: true, text: "done", code: undefined }]);
    expect(peer.frames[1]).toEqual({ t: "reply", id: "x1", ok: true });

    const noId = await connect(h.path, hello("main", "main"));
    await noId.waitFor(1);
    noId.write({ t: "stop" });
    await noId.waitFor(2);
    expect(noId.frames[1]).toMatchObject({ t: "reply", ok: true });
  });

  test("one envelope reaches exactly one client: the lowest registration sequence", async () => {
    const h = await harness();
    const first = await connect(h.path, hello("main", "main"));
    await first.waitFor(1);
    const second = await connect(h.path, hello("main", "main"));
    await second.waitFor(1);

    expect(await h.server.pushMail(envelope("m1"))).toBe(true);
    await first.waitFor(2);
    expect(first.frames[1]).toMatchObject({ t: "mail", envelope: { id: "m1" } });
    expect(second.frames).toHaveLength(1);

    expect(await h.server.pushMail(envelope("m2", "main"))).toBe(true);
    await first.waitFor(3);
    expect(first.frames[2]).toMatchObject({ t: "mail", envelope: { id: "m2" } });
    expect(second.frames).toHaveLength(1);
  });

  test("an addressed envelope goes only to the client with that agent", async () => {
    const h = await harness();
    const main = await connect(h.path, hello("main", "main"));
    await main.waitFor(1);
    const worker = await connect(h.path, hello("worker", "sub"));
    await worker.waitFor(1);

    expect(await h.server.pushMail(envelope("m1", "worker"))).toBe(true);
    await worker.waitFor(2);
    expect(worker.frames[1]).toMatchObject({ t: "mail", envelope: { id: "m1" } });
    expect(main.frames).toHaveLength(1);

    expect(await h.server.pushMail(envelope("m2", "nobody"))).toBe(false);
    expect(main.frames).toHaveLength(1);
    expect(worker.frames).toHaveLength(2);

    expect(h.server.pushAskIn({ t: "ask.in", id: "a1", from: "rea", node: "n", maxTokens: 4, consentRequired: false, questionSha256: "e".repeat(64), question: "why?", agent: "worker" })).toBe(true);
    await worker.waitFor(3);
    expect(worker.frames[2]).toMatchObject({ t: "ask.in", id: "a1" });
    expect(h.server.pushAskIn({ t: "ask.in", id: "a2", from: "rea", node: "n", maxTokens: 4, consentRequired: false, questionSha256: "e".repeat(64), question: "why?", agent: "ghost" })).toBe(false);
    expect(h.server.pushAskIn({ t: "ask.in", id: "a3", from: "rea", node: "n", maxTokens: 4, consentRequired: false, questionSha256: "e".repeat(64), question: "why?" })).toBe(true);
    await main.waitFor(2);
    expect(main.frames[1]).toMatchObject({ t: "ask.in", id: "a3" });
  });

  test("mail is re-queued when the chosen client disconnects before reporting delivered", async () => {
    const h = await harness();
    const first = await connect(h.path, hello("main", "main"));
    await first.waitFor(1);
    const second = await connect(h.path, hello("main", "main"));
    await second.waitFor(1);

    expect(await h.server.pushMail(envelope("m1"))).toBe(true);
    await first.waitFor(2);
    first.socket.destroy();
    await second.waitFor(2);
    expect(second.frames[1]).toMatchObject({ t: "mail", envelope: { id: "m1" } });

    // Nothing eligible is left: the envelope goes back to the spool instead of being lost.
    second.socket.destroy();
    await until(
      () => h.server.clients === 0,
      "all sessions dropped",
    );

    const third = await connect(h.path, hello("main", "main"));
    await third.waitFor(1);
    expect(await h.server.pushMail(envelope("m2"))).toBe(true);
    await third.waitFor(2);
    third.write({ t: "delivered", ids: ["m2"] });
    await until(
      () => h.marked.length > 0,
      "the pushed envelope was marked delivered",
      () => `marked=${JSON.stringify(h.marked)}`,
    );
    third.socket.destroy();
    await until(
      () => h.server.clients === 0,
      "all sessions dropped",
    );
    // Delivered mail is not re-queued to a later session.
    const fourth = await connect(h.path, hello("main", "main"));
    await fourth.waitFor(1);
    await tick();
    expect(fourth.frames).toHaveLength(1);
  });

  test("a heartbeat keeps an idle session connected and leaves its mail and grants alone", async () => {
    // The real socket idle clock: a session that beats every third of the window stays connected.
    const h = await harness({ idleTimeoutMs: 120 });
    h.mailbox = { items: [envelope("a", "main")], scanned: 1, truncated: false };
    const peer = await connect(h.path, hello("main", "main"));
    await peer.waitFor(1);
    peer.write({ t: "inbox", id: "i1", limit: 10 });
    await peer.waitFor(2);
    expect(h.server.clients).toBe(1);

    const beating = beat(peer);
    // Real wall clock on purpose: the socket idle timer inside the server cannot be faked here.
    await new Promise<void>((resolve) => setTimeout(resolve, 400));
    clearInterval(beating);
    expect(peer.closed).toBe(false);
    expect(h.server.clients).toBe(1);

    // A heartbeat answers nothing, creates no spool entry and touches no grant.
    expect(peer.frames.map((frame) => frame.t)).toEqual(["welcome", "inbox.items"]);
    expect(h.consents).toEqual([]);
    expect(h.replies).toEqual([]);
    expect(h.marked).toEqual([]);

    // The connection still serves a request after the idle window would have reaped it.
    peer.write({ t: "status", id: "s1" });
    await peer.waitFor(3);
    expect(peer.frames[2]).toMatchObject({ t: "status", id: "s1", clients: 1 });
  });

  test("a heartbeat cannot mark an envelope delivered or consume a consent grant", async () => {
    const h = await harness();
    h.mailbox = { items: [envelope("a", "main")], scanned: 1, truncated: false };
    const peer = await connect(h.path, hello("main", "main"));
    await peer.waitFor(1);

    // `ping` takes no field at all, so no id can ride on it.
    peer.write({ t: "ping" });
    peer.raw('{"t":"ping","id":"c1","ids":["a"],"allow":true}\n');
    await peer.waitFor(2);
    expect(peer.frames[1]).toMatchObject({ t: "error", code: "bad_frame" });
    await waitClosed(peer, "the ping carrying fields closed the socket");

    // Nothing was delivered and no grant was created, so a later `delivered` is refused as usual.
    expect(h.marked).toEqual([]);
    expect(h.consents).toEqual([]);
    expect(h.mailbox.items.map((item) => item.id)).toEqual(["a"]);
    expect(h.server.clients).toBe(0);
  });

  test("a client that stops beating is still reaped and its queued envelope reaches the next one", async () => {
    // The idle window is the socket's own real timer, so this reaping cannot be driven by a clock.
    const h = await harness({ idleTimeoutMs: 60 });
    const first = await connect(h.path, hello("main", "main"));
    await first.waitFor(1);
    const second = await connect(h.path, hello("main", "main"));
    await second.waitFor(1);
    const beats = [beat(first), beat(second)];

    expect(await h.server.pushMail(envelope("m1"))).toBe(true);
    await first.waitFor(2);
    expect(first.frames[1]).toMatchObject({ t: "mail", envelope: { id: "m1" } });

    // A beat is not a lease: silence past the window still reaps the session, and its envelope
    // goes to the one that is still alive.
    clearInterval(beats[0]!);
    await waitClosed(first, "the silent session was reaped by the idle timeout");
    await second.waitFor(2);
    expect(second.frames[1]).toMatchObject({ t: "mail", envelope: { id: "m1" } });
    expect(h.server.clients).toBe(1);
    expect(h.marked).toEqual([]);
    clearInterval(beats[1]!);
  });

  test("pull is honoured only for the primary client", async () => {
    const h = await harness();
    h.mailbox = { items: [envelope("a")], scanned: 1, truncated: false };
    const main = await connect(h.path, hello("main", "main"));
    await main.waitFor(1);
    const second = await connect(h.path, hello("main", "main"));
    await second.waitFor(1);
    const sub = await connect(h.path, hello("worker", "sub"));
    await sub.waitFor(1);

    second.write({ t: "pull", id: "p1", limit: 5 });
    await second.waitFor(2);
    expect(second.frames[1]).toMatchObject({ t: "error", id: "p1", code: "unsupported" });

    sub.write({ t: "pull", id: "p2", limit: 5 });
    await sub.waitFor(2);
    expect(sub.frames[1]).toMatchObject({ t: "error", id: "p2", code: "unsupported" });

    main.write({ t: "pull", id: "p3", limit: 5 });
    await main.waitFor(2);
    expect(main.frames[1]).toMatchObject({ t: "inbox.items", id: "p3", scanned: 1 });

    // Once the primary leaves, the next main client becomes primary.
    main.socket.destroy();
    await until(
      () => h.server.clients === 2,
      "the primary session dropped",
    );
    second.write({ t: "pull", id: "p4", limit: 5 });
    await second.waitFor(3);
    expect(second.frames[2]).toMatchObject({ t: "inbox.items", id: "p4" });
  });

  test("a blob-backed envelope carries the local path only when the blob is present", async () => {
    const h = await harness();
    const peer = await connect(h.path, hello("main", "main"));
    await peer.waitFor(1);
    const withBlob = envelope("m1", "main");
    withBlob.blob = { sha256: "f".repeat(64), size: 2, name: "n" };
    expect(await h.server.pushMail(withBlob)).toBe(true);
    await peer.waitFor(2);
    expect(peer.frames[1]).toMatchObject({ t: "mail", envelope: { id: "m1" } });
    expect((peer.frames[1] as Extract<IpcFrame, { t: "mail" }>).blobPath).toBeUndefined();
    h.blobs.add("f".repeat(64));
    expect(await h.server.pushMail(withBlob)).toBe(true);
    await peer.waitFor(3);
    expect(peer.frames[2]).toMatchObject({ t: "mail", blobPath: join(h.root, "blobs", "f".repeat(64)) });
  });

  test("only a session that was handed an envelope may report it delivered", async () => {
    const h = await harness();
    h.mailbox = { items: [envelope("a"), envelope("b")], scanned: 2, truncated: false };
    const main = await connect(h.path, hello("main", "main"));
    await main.waitFor(1);
    const sub = await connect(h.path, hello("worker", "sub"));
    await sub.waitFor(1);

    // A session that was never given the mail cannot swallow it.
    sub.write({ t: "delivered", ids: ["a"] });
    await until(
      () => h.logs.includes("ipc delivered refused: id not handed to this session"),
      "a foreign `delivered` was refused",
    );
    expect(h.marked).toHaveLength(0);

    main.write({ t: "inbox", limit: 10 });
    await main.waitFor(2);
    const given = (main.frames[1] as Extract<IpcFrame, { t: "inbox.items" }>).items;
    expect(given.map((item) => item.envelope.id)).toEqual(["a", "b"]);

    // Exactly the ids it was given, and not one more.
    main.write({ t: "delivered", ids: ["a", "never-handed"] });
    await until(
      () => h.marked.length === 1,
      "the envelope was marked delivered",
    );
    expect(h.marked[0]).toEqual({ ids: ["a"], sessionId: "session-main" });

    // What it did not confirm is still undelivered and comes back on the next drain.
    main.write({ t: "inbox", limit: 10 });
    await main.waitFor(3);
    const rest = (main.frames[2] as Extract<IpcFrame, { t: "inbox.items" }>).items;
    expect(rest.map((item) => item.envelope.id)).toEqual(["b"]);
  });

  test("a pushed envelope may be claimed only by the session that received it", async () => {
    const h = await harness();
    const first = await connect(h.path, hello("main", "main"));
    await first.waitFor(1);
    const second = await connect(h.path, hello("main", "main"));
    await second.waitFor(1);

    expect(await h.server.pushMail(envelope("m1"))).toBe(true);
    await first.waitFor(2);

    second.write({ t: "delivered", ids: ["m1"] });
    await until(
      () => h.logs.includes("ipc delivered refused: id not handed to this session"),
      "a foreign `delivered` was refused",
    );
    expect(h.marked).toHaveLength(0);

    first.write({ t: "delivered", ids: ["m1"] });
    await until(
      () => h.marked.length === 1,
      "the envelope was marked delivered",
    );
    expect(h.marked[0]).toEqual({ ids: ["m1"], sessionId: "session-main" });

    // The claim cancelled the deadline, so nothing is re-dispatched afterwards.
    h.expireDeliveries();
    expect(second.frames).toHaveLength(1);
  });

  test("an envelope nobody confirms is re-dispatched when the deadline passes", async () => {
    const h = await harness();
    const first = await connect(h.path, hello("main", "main"));
    await first.waitFor(1);
    const second = await connect(h.path, hello("main", "main"));
    await second.waitFor(1);

    expect(await h.server.pushMail(envelope("m1"))).toBe(true);
    await first.waitFor(2);
    h.expireDeliveries();
    await second.waitFor(2);
    expect(second.frames[1]).toMatchObject({ t: "mail", envelope: { id: "m1" } });
    expect(h.logs).toContain("ipc delivery deadline passed; re-dispatching");

    // The session that let it lapse can no longer claim it; the new holder can.
    first.write({ t: "delivered", ids: ["m1"] });
    await until(
      () => h.logs.filter((line) => line.includes("delivered refused")).length === 1,
      "the lapsed holder was refused",
    );
    expect(h.marked).toHaveLength(0);
    second.write({ t: "delivered", ids: ["m1"] });
    await until(
      () => h.marked.length === 1,
      "the envelope was marked delivered",
    );
    expect(h.marked[0]).toEqual({ ids: ["m1"], sessionId: "session-main" });

    // With nobody else eligible the envelope goes back to the spool for the next drain.
    const alone = await harness();
    const only = await connect(alone.path, hello("main", "main"));
    await only.waitFor(1);
    expect(await alone.server.pushMail(envelope("m2"))).toBe(true);
    await only.waitFor(2);
    alone.expireDeliveries();
    await until(
      () => alone.logs.includes("ipc delivery deadline passed; re-dispatching"),
      "the delivery deadline lapsed",
    );
    only.write({ t: "delivered", ids: ["m2"] });
    await until(
      () => alone.logs.includes("ipc delivered refused: id not handed to this session"),
      "the lapsed `delivered` was refused",
    );
    expect(alone.marked).toHaveLength(0);
  });

  test("a session that never reads cannot make the daemon buffer the backlog", async () => {
    const h = await harness();
    const stalled = createConnection(h.path);
    await new Promise<void>((resolve, reject) => {
      stalled.once("connect", resolve);
      stalled.once("error", reject);
    });
    stalled.write(encodeIpcFrame(hello("main", "main")));
    // No "data" listener and no resume(): the socket stays paused for the whole push.
    await until(
      () => h.server.clients === 1,
      "the session registered",
    );

    for (let i = 0; i < 400; i++) expect(await h.server.pushMail(envelope(`m${i}`))).toBe(true);
    // Backpressure holds the kernel buffer at one high-water mark instead of 400 frames.
    expect(h.server.bufferedBytes).toBeLessThan(64 * 1024);
    expect(h.server.pendingWrites).toBeGreaterThan(0);

    // Once the session reads, the queue drains and nothing is left in memory.
    // `pendingWrites` alone can read 0 between two frames while the socket still holds bytes,
    // so the wait is on both counters and the assertion runs on the settled state.
    let received = 0;
    stalled.on("data", (chunk: Buffer) => {
      received += chunk.byteLength;
    });
    await until(
      () => h.server.pendingWrites === 0 && h.server.bufferedBytes === 0,
      "the write queue and the socket buffer drained",
      () => `pendingWrites=${h.server.pendingWrites}, bufferedBytes=${h.server.bufferedBytes}, received=${received}`,
    );
    expect(h.server.pendingWrites).toBe(0);
    expect(h.server.bufferedBytes).toBe(0);
    expect(received).toBeGreaterThan(0);
  });

  test("a session that dies with a backlog queued loses nothing: the next one gets the mail", async () => {
    const h = await harness();
    const stalled = createConnection(h.path);
    await new Promise<void>((resolve, reject) => {
      stalled.once("connect", resolve);
      stalled.once("error", reject);
    });
    stalled.write(encodeIpcFrame(hello("main", "main")));
    await until(
      () => h.server.clients === 1,
      "the session registered",
    );
    const second = await connect(h.path, hello("main", "main"));
    await second.waitFor(1);

    // The first session is handed everything and never reads, so the queue holds the backlog.
    for (let i = 0; i < 50; i++) expect(await h.server.pushMail(envelope(`m${i}`))).toBe(true);
    expect(h.server.pendingWrites).toBeGreaterThan(0);
    expect(second.frames).toHaveLength(1);

    // It dies with the backlog still queued: the queue fails, the session is dropped, the mail moves on.
    stalled.destroy();
    await until(
      () => h.server.pendingWrites === 0,
      "the write queue drained",
    );
    await second.waitFor(51);
    expect(second.frames.filter((frame) => frame.t === "mail")).toHaveLength(50);
    expect(h.server.clients).toBe(1);
  });

  test("a reply to a session that died while the outbox was busy is dropped, not thrown", async () => {
    const h = await harness({ idleTimeoutMs: 40 });
    h.gateSend = true;
    const peer = await connect(h.path, hello("main", "main"));
    await peer.waitFor(1);
    peer.write({ t: "say", id: "r1", to: "rea", text: "hello" });
    await until(
      () => h.sent.length === 1,
      "the outbox received the envelope",
    );

    // The session goes silent, so its socket times out while the outbox is still working.
    await waitClosed(peer, "the idle socket timed out");
    expect(h.server.clients).toBe(0);

    // The answer arrives for a socket that is already gone: the write fails and is swallowed.
    h.releaseSend();
    await until(
      () => h.server.pendingWrites === 0,
      "the write queue drained",
    );
    expect(peer.frames).toHaveLength(1);
    expect(h.server.clients).toBe(0);
  });

  test("closing twice is safe, drops a queued backlog and removes the socket file", async () => {
    const h = await harness();
    const stalled = createConnection(h.path);
    await new Promise<void>((resolve, reject) => {
      stalled.once("connect", resolve);
      stalled.once("error", reject);
    });
    stalled.write(encodeIpcFrame(hello("main", "main")));
    await until(
      () => h.server.clients === 1,
      "the session registered",
    );
    for (let i = 0; i < 400; i++) expect(await h.server.pushMail(envelope(`n${i}`))).toBe(true);
    expect(h.server.pendingWrites).toBeGreaterThan(0);

    await h.server.close();
    // A deliberate shutdown fails the queued writes without logging them as socket failures.
    expect(h.server.pendingWrites).toBe(0);
    expect(h.logs).not.toContain("ipc write failed: socket closed");
    await h.server.close();
    expect(h.server.clients).toBe(0);
    await expect(stat(h.path)).rejects.toThrow();
  });
});

/** One event-loop turn; every wait in this file is a bounded loop over it. */
function tick(): Promise<void> {
  return new Promise<void>((resolve) => setImmediate(resolve));
}

/**
 * Yields to the event loop until `predicate` holds, and fails with what was observed instead
 * of hanging until the CI step timeout.
 */
async function until(predicate: () => boolean, describe: string, observed?: () => string): Promise<void> {
  const deadline = Date.now() + UNTIL_TIMEOUT_MS;
  while (!predicate()) {
    if (Date.now() > deadline) {
      const state = observed === undefined ? "" : ` (${observed()})`;
      throw new Error(`until: condition not met after ${UNTIL_TIMEOUT_MS}ms — ${describe}${state}`);
    }
    await tick();
  }
}

/** Beats a third of the idle window, exactly as a live session does. */
function beat(peer: Peer): Timer {
  return setInterval(() => peer.write({ t: "ping" }), 20);
}

/** Waits for the daemon to close a peer socket; fails with the peer's state, not by hanging. */
async function waitClosed(peer: Peer, describe = "the daemon closed the socket"): Promise<void> {
  await until(
    () => peer.closed,
    describe,
    () => `closed=${peer.closed}, frames=${peer.frames.length}, tags=${peer.frames.map((frame) => frame.t).join(",")}`,
  );
}
