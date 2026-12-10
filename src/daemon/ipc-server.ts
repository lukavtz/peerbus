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
} from "../shared/ipc.ts";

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
}

interface Client {
  seq: number;
  readonly socket: Socket;
  readonly reader: IpcReader;
  agent: string;
  kind: ClientKind;
  sessionId: string;
  hello: boolean;
}

interface Queued {
  readonly item: MailItem;
  readonly tried: Set<number>;
  seq: number;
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
    for (const client of this.#clients.splice(0)) client.socket.destroy();
    this.#queue.clear();
    const server = this.#server;
    this.#server = undefined;
    if (server === undefined) return;
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await rm(this.#path, { force: true });
  }

  /** Pushes one envelope to exactly one client; the daemon, never the extension, picks the recipient. */
  async pushMail(envelope: Envelope): Promise<boolean> {
    const item: MailItem = { envelope };
    const blobPath = envelope.blob === undefined ? undefined : await this.#deps.blobPath(envelope.blob.sha256);
    if (blobPath !== undefined) item.blobPath = blobPath;
    const queued: Queued = { item, tried: new Set(), seq: -1 };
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
    const client = this.#pick(queued.item.envelope.agent, queued.tried);
    if (client === undefined) return false;
    queued.tried.add(client.seq);
    queued.seq = client.seq;
    const frame: DaemonFrame = { t: "mail", envelope: queued.item.envelope };
    if (queued.item.blobPath !== undefined) frame.blobPath = queued.item.blobPath;
    this.#write(client, frame);
    return true;
  }

  #write(client: Client, frame: DaemonFrame): void {
    client.socket.write(encodeIpcFrame(frame));
  }

  #accept(socket: Socket): void {
    const client: Client = {
      seq: -1,
      socket,
      reader: new IpcReader(),
      agent: "",
      kind: "main",
      sessionId: "",
      hello: false,
    };
    // One handler for both events: a socket error is always followed by a close, and an
    // unhandled "error" would take the daemon down.
    const gone = (): void => this.#drop(client);
    socket.on("data", (chunk: Buffer) => this.#onData(client, chunk));
    socket.on("error", gone);
    socket.on("close", gone);
  }

  #drop(client: Client): void {
    const index = this.#clients.indexOf(client);
    if (index === -1) return;
    this.#clients.splice(index, 1);
    // Mail handed to a session that vanished before its `delivered` goes to the next eligible one.
    for (const [id, queued] of this.#queue) {
      if (queued.seq !== client.seq) continue;
      if (!this.#dispatch(queued)) this.#queue.delete(id);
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

  #reject(client: Client, code: PeerBusCode, message: string): void {
    this.#write(client, { t: "error", code, message });
    client.socket.destroy();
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
        this.#write(client, { t: "hello", ok: false, close: true });
        client.socket.end();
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
      case "reply":
        this.#deps.onReply(frame.id, frame.ok, frame.text, frame.code);
        return true;
      case "stop":
        this.#write(client, { t: "reply", id: frame.id ?? randomUUID(), ok: true });
        this.#deps.onStop();
        return true;
      default:
        this.#reject(client, "bad_frame", "frame is not accepted from a client");
        return false;
    }
  }

  async #say(client: Client, id: string, to: string, agent: string | undefined, text: string, file: string | undefined): Promise<void> {
    const envelope: Envelope = { id: randomUUID(), kind: "say", from: this.#deps.self, to, hop: 0, text };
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
    for (const envelope of items) {
      if (envelope.agent === undefined ? client.kind !== "main" : envelope.agent !== client.agent) continue;
      const item: MailItem = { envelope };
      const blobPath = envelope.blob === undefined ? undefined : await this.#deps.blobPath(envelope.blob.sha256);
      if (blobPath !== undefined) item.blobPath = blobPath;
      withPaths.push(item);
    }
    this.#write(client, { t: "inbox.items", id, items: withPaths, scanned, truncated });
  }

  async #delivered(client: Client, ids: readonly string[]): Promise<void> {
    for (const id of ids) this.#queue.delete(id);
    await this.#deps.mailbox.markDelivered(ids, client.sessionId, this.#deps.nowMs());
  }
}
