import { randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { chmod, mkdir, rm } from "node:fs/promises";
import { createServer, type Server, type Socket } from "node:net";
import { join } from "node:path";
import type { Envelope } from "../protocol/envelope.ts";
import { PeerBusError, type PeerBusCode } from "../protocol/errors.ts";
import { ASK_MAX_CONTEXT_BYTES, ASK_MAX_TOKENS, ASK_TIMEOUT_MS, SAY_TOOL_WAIT_MS } from "../protocol/limits.ts";
import {
  assertIpcPath,
  encodeIpcFrame,
  IpcReader,
  isClientHello,
  parseFrame,
  type AskInFrame,
  type ClientKind,
  type DaemonFrame,
  type IpcFrame,
  type ListenMode,
  type MailItem,
  type SendOutcome,
  type SkippedItem,
} from "../shared/ipc.ts";
import { SendQueue } from "./auth.ts";
import type { Scheduler } from "./lifecycle.ts";

export interface Outbox {
  send(peerId: string, env: Envelope, waitMs: number): Promise<SendOutcome>;
  ask(
    peerId: string,
    env: Envelope,
    timeoutMs: number,
  ): Promise<{ ok: true; text: string } | { ok: false; code: PeerBusCode }>;
}

export interface Mailbox {
  undelivered(limit: number): Promise<{ items: Envelope[]; scanned: number; truncated: boolean }>;
  markDelivered(ids: readonly string[], sessionId: string, nowMs: number): Promise<void>;
}

export interface IpcStatus {
  listen: string;
  connections: number;
  pid: number;
  startedAt: number;
}

export interface IpcServerDeps {
  root: string;
  token: string;
  self: string;
  peers: string[];
  mode: ListenMode;
  platform: NodeJS.Platform;
  username: string;
  nowMs: () => number;
  /** Read late: the transport is opened after the IPC server exists. */
  outbox: () => Outbox;
  mailbox: Mailbox;
  status: () => IpcStatus;
  blobPath: (sha256: string) => Promise<string | undefined>;
  stageFile: (path: string) => Promise<{ sha256: string; size: number; name: string }>;
  onConsent: (id: string, allow: boolean) => void;
  onReply: (id: string, ok: boolean, text: string | undefined, code: PeerBusCode | undefined) => void;
  onStop: () => void;
  log: (message: string) => void;
  scheduler: Scheduler;
  /** A socket that says nothing for this long is destroyed. */
  idleTimeoutMs: number;
  /** How long a session has to report `delivered` before the envelope goes to the next one. */
  deliveryTimeoutMs: number;
}

interface Client {
  seq: number;
  readonly socket: Socket;
  readonly reader: IpcReader;
  readonly queue: SendQueue;
  /** Envelope ids this session was handed; only these may be reported `delivered`. */
  readonly handed: Set<string>;
  agent: string;
  kind: ClientKind;
  sessionId: string;
  hello: boolean;
}

interface Queued {
  readonly item: MailItem;
  readonly tried: Set<number>;
  seq: number;
  holder: Client | undefined;
  timer: { cancel(): void } | undefined;
}

export function generateIpcToken(): string {
  return randomBytes(32).toString("base64url");
}

/** `\\.\pipe\peerbus-<username>-<8 hex>` on Windows, `<root>/run/ipc.sock` elsewhere. */
export function ipcPathFor(root: string, platform: NodeJS.Platform, username: string): string {
  if (platform === "win32") return `\\\\.\\pipe\\peerbus-${username}-${randomBytes(4).toString("hex")}`;
  return join(root, "run", "ipc.sock");
}

export class IpcServer {
  readonly #deps: IpcServerDeps;
  readonly #sockets: Client[] = [];
  readonly #clients: Client[] = [];
  readonly #queue = new Map<string, Queued>();
  #server: Server | undefined;
  #path = "";
  #seq = 0;

  constructor(deps: IpcServerDeps) {
    this.#deps = deps;
  }

  get token(): string {
    return this.#deps.token;
  }

  get clients(): number {
    return this.#clients.length;
  }

  /** Frames queued for a socket that has not drained yet; 0 means nothing is held in memory. */
  get pendingWrites(): number {
    let total = 0;
    for (const client of this.#sockets) total += client.queue.pending;
    return total;
  }

  /** Bytes the kernel has not accepted yet; backpressure keeps this at one frame, never the whole backlog. */
  get bufferedBytes(): number {
    let total = 0;
    for (const client of this.#sockets) total += client.socket.writableLength;
    return total;
  }

  async start(): Promise<string> {
    this.#path = ipcPathFor(this.#deps.root, this.#deps.platform, this.#deps.username);
    assertIpcPath(this.#path, this.#deps.platform);
    await mkdir(join(this.#deps.root, "run"), { recursive: true, mode: 0o700 });
    await rm(this.#path, { force: true }); // a socket left by a crashed daemon blocks listen
    const server = createServer((socket) => this.#accept(socket));
    this.#server = server;
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(this.#path, () => {
        server.off("error", reject);
        resolve();
      });
    });
    // On Windows this is a no-op on the pipe; on POSIX it is what keeps other users out.
    await chmod(this.#path, 0o600);
    return this.#path;
  }

  async close(): Promise<void> {
    // A named pipe stays locked until every server-side handle is really gone.
    const closing = this.#sockets.splice(0).map(
      (client) =>
        new Promise<void>((resolve) => {
          client.socket.once("close", () => resolve());
          client.queue.close();
          client.socket.destroy();
        }),
    );
    this.#clients.length = 0;
    for (const queued of this.#queue.values()) queued.timer?.cancel();
    this.#queue.clear();
    const server = this.#server;
    this.#server = undefined;
    await Promise.all(closing);
    if (server === undefined) return;
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await rm(this.#path, { force: true });
  }

  /** Pushes one envelope to exactly one client; the daemon, never the extension, picks the recipient. */
  async pushMail(envelope: Envelope): Promise<boolean> {
    const item: MailItem = { envelope };
    const blobPath = envelope.blob === undefined ? undefined : await this.#deps.blobPath(envelope.blob.sha256);
    if (blobPath !== undefined) item.blobPath = blobPath;
    const queued: Queued = { item, tried: new Set(), seq: -1, holder: undefined, timer: undefined };
    this.#queue.set(envelope.id, queued);
    if (this.#dispatch(queued)) return true;
    this.#queue.delete(envelope.id); // nobody eligible: the envelope stays undelivered for the next drain
    return false;
  }

  pushAskIn(frame: AskInFrame): boolean {
    const client = this.#pick(frame.agent);
    if (client === undefined) return false;
    this.#write(client, frame);
    return true;
  }

  #pick(agent: string | undefined, exclude?: ReadonlySet<number>): Client | undefined {
    for (const client of this.#clients) {
      if (exclude?.has(client.seq) === true) continue;
      if (agent === undefined ? client.kind === "main" : client.agent === agent) return client;
    }
    return undefined;
  }

  #dispatch(queued: Queued): boolean {
    const id = queued.item.envelope.id;
    const client = this.#pick(queued.item.envelope.agent, queued.tried);
    if (client === undefined) return false;
    queued.tried.add(client.seq);
    queued.holder?.handed.delete(id);
    queued.holder = client;
    queued.seq = client.seq;
    client.handed.add(id);
    queued.timer?.cancel();
    queued.timer = this.#deps.scheduler.setTimeout(() => this.#expire(id), this.#deps.deliveryTimeoutMs);
    const frame: DaemonFrame = { t: "mail", envelope: queued.item.envelope };
    if (queued.item.blobPath !== undefined) frame.blobPath = queued.item.blobPath;
    this.#write(client, frame);
    return true;
  }

  /** The session that was handed the envelope never reported it; the next eligible one gets it. */
  #expire(id: string): void {
    const queued = this.#queue.get(id);
    if (queued === undefined) return;
    this.#deps.log("ipc delivery deadline passed; re-dispatching");
    if (!this.#dispatch(queued)) this.#forget(id);
  }

  #forget(id: string): void {
    const queued = this.#queue.get(id);
    if (queued === undefined) return;
    queued.timer?.cancel();
    queued.holder?.handed.delete(id);
    this.#queue.delete(id);
  }

  #send(client: Client, frame: DaemonFrame): Promise<void> {
    return client.queue.write(encodeIpcFrame(frame));
  }

  /** Fire-and-forget: a session whose socket died mid-queue is dropped, which re-routes its mail. */
  #write(client: Client, frame: DaemonFrame): void {
    void this.#send(client, frame).catch(() => client.socket.destroy());
  }

  #accept(socket: Socket): void {
    const client: Client = {
      seq: -1,
      socket,
      reader: new IpcReader(),
      queue: new SendQueue(socket),
      handed: new Set(),
      agent: "",
      kind: "main",
      sessionId: "",
      hello: false,
    };
    this.#sockets.push(client);
    // One handler for both events: a socket error is always followed by a close, and an
    // unhandled "error" would take the daemon down.
    const gone = (): void => this.#drop(client);
    socket.setTimeout(this.#deps.idleTimeoutMs, () => socket.destroy());
    socket.on("data", (chunk: Buffer) => this.#onData(client, chunk));
    socket.on("error", gone);
    socket.on("close", gone);
  }

  #drop(client: Client): void {
    const socketIndex = this.#sockets.indexOf(client);
    if (socketIndex !== -1) this.#sockets.splice(socketIndex, 1);
    const index = this.#clients.indexOf(client);
    if (index === -1) return;
    this.#clients.splice(index, 1);
    // Mail handed to a session that vanished before its `delivered` goes to the next eligible one.
    for (const [id, queued] of this.#queue) {
      if (queued.seq !== client.seq) continue;
      if (!this.#dispatch(queued)) this.#forget(id);
    }
  }

  #onData(client: Client, chunk: Buffer): void {
    let lines: Buffer[];
    try {
      lines = client.reader.feed(chunk);
    } catch {
      client.socket.destroy();
      return;
    }
    for (const line of lines) {
      let frame: IpcFrame;
      try {
        frame = parseFrame(line);
      } catch {
        this.#reject(client, "bad_frame", "malformed ipc frame");
        return;
      }
      if (!this.#handle(client, frame)) return;
    }
  }

  /** Queues a terminal frame, then half-closes once the socket has taken it. */
  #refuse(client: Client, frame: DaemonFrame): void {
    void this.#send(client, frame).finally(() => client.socket.end());
  }

  #reject(client: Client, code: PeerBusCode, message: string): void {
    this.#refuse(client, { t: "error", code, message });
  }

  /** False ends the connection. */
  #handle(client: Client, frame: IpcFrame): boolean {
    if (frame.t === "hello") {
      if (client.hello || !isClientHello(frame)) {
        this.#reject(client, "bad_frame", "hello is accepted once, as the first frame");
        return false;
      }
      const expected = Buffer.from(this.#deps.token, "utf8");
      const given = Buffer.from(frame.token, "utf8");
      // timingSafeEqual throws on unequal lengths, so the length is compared first.
      if (given.byteLength !== expected.byteLength || !timingSafeEqual(given, expected)) {
        this.#refuse(client, { t: "hello", ok: false, close: true });
        return false;
      }
      client.agent = frame.agent;
      client.kind = frame.kind;
      client.sessionId = frame.sessionId;
      client.hello = true;
      client.seq = this.#seq++;
      this.#clients.push(client);
      this.#write(client, { t: "welcome", self: this.#deps.self, peers: this.#deps.peers, mode: this.#deps.mode });
      return true;
    }
    if (!client.hello) {
      this.#reject(client, "bad_frame", "hello must be the first frame");
      return false;
    }
    switch (frame.t) {
      case "say":
        void this.#say(client, frame.id ?? randomUUID(), frame.to, frame.agent, frame.text, frame.file);
        return true;
      case "ask":
        void this.#ask(client, frame.id ?? randomUUID(), frame.to, frame.text, frame.maxTokens, frame.timeoutMs);
        return true;
      case "inbox":
      case "pull":
        void this.#inbox(client, frame.id ?? randomUUID(), frame.limit, frame.t === "pull");
        return true;
      case "delivered":
        void this.#delivered(client, frame.ids);
        return true;
      case "status": {
        const status = this.#deps.status();
        const reply: DaemonFrame = {
          t: "status",
          self: this.#deps.self,
          peers: this.#deps.peers,
          mode: this.#deps.mode,
          listen: status.listen,
          connections: status.connections,
          clients: this.#clients.length,
          pid: status.pid,
          startedAt: status.startedAt,
        };
        if (frame.id !== undefined) reply.id = frame.id;
        this.#write(client, reply);
        return true;
      }
      case "consent":
        this.#deps.onConsent(frame.id, frame.allow);
        return true;
      // Liveness only: it touches no grant, no spool entry and no hand-off, so it cannot
      // acknowledge anything. The idle timer was reset by the read itself.
      case "ping":
        return true;
      case "reply":
        this.#deps.onReply(frame.id, frame.ok, frame.text, frame.code);
        return true;
      case "stop": {
        // The answer must reach the socket before the daemon tears everything down.
        const done = (): void => this.#deps.onStop();
        void this.#send(client, { t: "reply", id: frame.id ?? randomUUID(), ok: true }).then(done, done);
        return true;
      }
      default:
        this.#reject(client, "bad_frame", "frame is not accepted from a client");
        return false;
    }
  }

  async #say(client: Client, id: string, to: string, agent: string | undefined, text: string, file: string | undefined): Promise<void> {
    // An absent `agent` names nobody: the envelope is an inbox, never a wake for a guessed recipient.
    const envelope: Envelope = { id: randomUUID(), kind: agent === undefined ? "inbox" : "say", from: this.#deps.self, to, hop: 0, text };
    if (agent !== undefined) envelope.agent = agent;
    try {
      if (file !== undefined) envelope.blob = await this.#deps.stageFile(file);
      const outcome = await this.#deps.outbox().send(to, envelope, SAY_TOOL_WAIT_MS);
      this.#write(client, { t: "reply", id, ok: outcome !== "rejected", outcome });
    } catch (err) {
      this.#fail(client, id, err);
    }
  }

  async #ask(client: Client, id: string, to: string, text: string, maxTokens?: number, timeoutMs?: number): Promise<void> {
    const envelope: Envelope = {
      id: randomUUID(),
      kind: "ask",
      from: this.#deps.self,
      to,
      hop: 0,
      text,
      ask: {
        maxTokens: maxTokens ?? ASK_MAX_TOKENS,
        maxContextBytes: ASK_MAX_CONTEXT_BYTES,
        timeoutMs: timeoutMs ?? ASK_TIMEOUT_MS,
      },
    };
    try {
      const answer = await this.#deps.outbox().ask(to, envelope, envelope.ask!.timeoutMs);
      if (answer.ok) this.#write(client, { t: "reply", id, ok: true, text: answer.text });
      else this.#write(client, { t: "reply", id, ok: false, code: answer.code });
    } catch (err) {
      this.#fail(client, id, err);
    }
  }

  #fail(client: Client, id: string, err: unknown): void {
    const code: PeerBusCode = err instanceof PeerBusError ? err.code : "internal";
    this.#deps.log(`ipc request failed: ${code}`);
    this.#write(client, { t: "reply", id, ok: false, code });
  }

  async #inbox(client: Client, id: string, limit: number, pull: boolean): Promise<void> {
    if (pull && this.#pick(undefined) !== client) {
      this.#write(client, { t: "error", id, code: "unsupported", message: "pull is reserved for the primary session" });
      return;
    }
    const { items, scanned, truncated } = await this.#deps.mailbox.undelivered(limit);
    const withPaths: MailItem[] = [];
    const skipped: SkippedItem[] = [];
    for (const envelope of items) {
      // Already handed to a live session: a second copy here would spend the tokens twice.
      const inFlight = this.#queue.has(envelope.id);
      if (inFlight || (envelope.agent === undefined ? client.kind !== "main" : envelope.agent !== client.agent)) {
        // Not this client's mail to read: report it, so an empty `items` never looks like an empty
        // spool. It is not handed over, so this client cannot ack it.
        skipped.push({ id: envelope.id, agent: envelope.agent ?? "(inbox)" });
        continue;
      }
      const item: MailItem = { envelope };
      const blobPath = envelope.blob === undefined ? undefined : await this.#deps.blobPath(envelope.blob.sha256);
      if (blobPath !== undefined) item.blobPath = blobPath;
      client.handed.add(envelope.id);
      withPaths.push(item);
    }
    this.#write(client, { t: "inbox.items", id, items: withPaths, scanned, truncated, skipped });
  }

  async #delivered(client: Client, ids: readonly string[]): Promise<void> {
    const owned: string[] = [];
    let refused = 0;
    for (const id of ids) {
      if (!client.handed.delete(id)) {
        refused += 1;
        continue;
      }
      owned.push(id);
      this.#forget(id);
    }
    if (refused > 0) this.#deps.log("ipc delivered refused: id not handed to this session");
    if (owned.length === 0) return;
    await this.#deps.mailbox.markDelivered(owned, client.sessionId, this.#deps.nowMs());
  }
}
