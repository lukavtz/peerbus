import { PEER_ID, parseJson, validateEnvelope, type Envelope } from "../protocol/envelope.ts";
import { PEERBUS_CODES, PeerBusError, type PeerBusCode } from "../protocol/errors.ts";
import {
  ASK_MAX_TOKENS_MAX,
  ASK_TIMEOUT_MAX_MS,
  ASK_TIMEOUT_MIN_MS,
  IPC_MAX_FRAME_BYTES,
  MAX_UNDELIVERED,
} from "../protocol/limits.ts";

export type ClientKind = "main" | "sub";
export type SendOutcome = "delivered" | "duplicate" | "pending" | "rejected";
export type ListenMode = "tailnet" | "loopback";

export interface HelloFrame {
  t: "hello";
  token: string;
  agent: string;
  kind: ClientKind;
  sessionId: string;
  pid: number;
}
export interface SayFrame {
  t: "say";
  id?: string;
  to: string;
  agent?: string;
  text: string;
  file?: string;
}
export interface AskFrame {
  t: "ask";
  id?: string;
  to: string;
  text: string;
  maxTokens?: number;
  timeoutMs?: number;
}
export interface InboxFrame {
  t: "inbox";
  id?: string;
  limit: number;
}
export interface DeliveredFrame {
  t: "delivered";
  ids: string[];
}
export interface StatusRequest {
  t: "status";
  id?: string;
}
export interface ConsentFrame {
  t: "consent";
  id: string;
  allow: boolean;
}
export interface PullFrame {
  t: "pull";
  id?: string;
  limit: number;
}
export interface StopFrame {
  t: "stop";
  id?: string;
}
/** Proves the session is alive; it carries nothing and the daemon answers nothing. */
export interface PingFrame {
  t: "ping";
}
/** `reply` travels both ways: the daemon answers `say`/`ask`, the session answers `ask.in`. */
export type ClientFrame =
  | HelloFrame
  | SayFrame
  | AskFrame
  | InboxFrame
  | DeliveredFrame
  | StatusRequest
  | ConsentFrame
  | PullFrame
  | StopFrame
  | PingFrame
  | ReplyFrame;

export interface HelloReply {
  t: "hello";
  ok: boolean;
  close?: boolean;
}
export interface WelcomeFrame {
  t: "welcome";
  self: string;
  peers: string[];
  mode: ListenMode;
}
/** A spooled envelope plus the local path of its blob once the blob has been fetched. */
export interface MailItem {
  envelope: Envelope;
  blobPath?: string;
}
export interface MailFrame extends MailItem {
  t: "mail";
}
export interface AskInFrame {
  t: "ask.in";
  id: string;
  from: string;
  node: string;
  maxTokens: number;
  consentRequired: boolean;
  questionSha256: string;
  /** The question itself, so the session can run the side turn; untrusted peer data. */
  question: string;
  agent?: string;
}
export interface ReplyFrame {
  t: "reply";
  id: string;
  ok: boolean;
  text?: string;
  code?: PeerBusCode;
  outcome?: SendOutcome;
}
/** An undelivered envelope this client may not read: id and addressee only, never its text or blob. */
export interface SkippedItem {
  id: string;
  agent: string;
}
export interface InboxItemsFrame {
  t: "inbox.items";
  id?: string;
  items: MailItem[];
  scanned: number;
  truncated: boolean;
  /**
   * Envelopes that exist and are undelivered but addressed to another agent, so `items` is never
   * ambiguous. The daemon always sends it; a peer that omits it is treated as having skipped nothing.
   */
  skipped?: SkippedItem[];
}
export interface StatusFrame {
  t: "status";
  id?: string;
  self: string;
  peers: string[];
  mode: ListenMode;
  listen: string;
  connections: number;
  clients: number;
  pid: number;
  startedAt: number;
}
export interface ErrorFrame {
  t: "error";
  id?: string;
  code: PeerBusCode;
  message: string;
}
export type DaemonFrame =
  | HelloReply
  | WelcomeFrame
  | MailFrame
  | AskInFrame
  | ReplyFrame
  | InboxItemsFrame
  | StatusFrame
  | ErrorFrame;
export type IpcFrame = ClientFrame | DaemonFrame;
/** Frames that answer a request and carry its `id`. */
export type AnswerFrame = ReplyFrame | InboxItemsFrame | StatusFrame | ErrorFrame;

const NEWLINE = 0x0a;
const SHA256 = /^[0-9a-f]{64}$/;
const MAX_PID = 2 ** 31 - 1;

/**
 * Every tag has its own key allowlist, so `__proto__`, `constructor` and `prototype` are
 * rejected by not being listed; `parseJson` rejects duplicate keys and deep nesting first.
 */
const KEYS: Record<string, Readonly<Record<string, true>>> = {
  "hello:client": { t: true, token: true, agent: true, kind: true, sessionId: true, pid: true },
  "hello:daemon": { t: true, ok: true, close: true },
  say: { t: true, id: true, to: true, agent: true, text: true, file: true },
  ask: { t: true, id: true, to: true, text: true, maxTokens: true, timeoutMs: true },
  inbox: { t: true, id: true, limit: true },
  pull: { t: true, id: true, limit: true },
  stop: { t: true, id: true },
  ping: { t: true },
  delivered: { t: true, ids: true },
  "status:request": { t: true, id: true },
  "status:daemon": {
    t: true,
    id: true,
    self: true,
    peers: true,
    mode: true,
    listen: true,
    connections: true,
    clients: true,
    pid: true,
    startedAt: true,
  },
  consent: { t: true, id: true, allow: true },
  welcome: { t: true, self: true, peers: true, mode: true },
  mail: { t: true, envelope: true, blobPath: true },
  "ask.in": {
    t: true,
    id: true,
    from: true,
    node: true,
    maxTokens: true,
    consentRequired: true,
    questionSha256: true,
    question: true,
    agent: true,
  },
  reply: { t: true, id: true, ok: true, text: true, code: true, outcome: true },
  "inbox.items": { t: true, id: true, items: true, scanned: true, truncated: true, skipped: true },
  error: { t: true, id: true, code: true, message: true },
};

function fail(detail: string): never {
  throw new PeerBusError("bad_frame", detail);
}

function object(value: unknown, where: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) fail(`${where} must be an object`);
  return value as Record<string, unknown>;
}

function checkKeys(value: Record<string, unknown>, allowed: Readonly<Record<string, true>>, where: string): void {
  for (const key of Object.keys(value)) if (allowed[key] !== true) fail(`${where}: unknown field`);
}

function str(value: unknown, where: string): string {
  if (typeof value !== "string" || value.length === 0) fail(`${where} must be a non-empty string`);
  return value;
}

function int(value: unknown, where: string, min: number, max: number): number {
  if (typeof value !== "number" || !Number.isInteger(value) || value < min || value > max) fail(`${where} out of range`);
  return value;
}

function bool(value: unknown, where: string): boolean {
  if (typeof value !== "boolean") fail(`${where} must be a boolean`);
  return value;
}

function code(value: unknown, where: string): PeerBusCode {
  const text = str(value, where);
  if (!(PEERBUS_CODES as readonly string[]).includes(text)) fail(`${where} is not an error code`);
  return text as PeerBusCode;
}

function mode(value: unknown): ListenMode {
  if (value !== "tailnet" && value !== "loopback") fail("mode must be tailnet or loopback");
  return value;
}

function strings(value: unknown, where: string): string[] {
  if (!Array.isArray(value)) fail(`${where} must be an array`);
  return value.map((item, index) => str(item, `${where}[${index}]`));
}

function envelope(value: unknown): Envelope {
  const env = object(value, "envelope");
  return validateEnvelope(env, { from: str(env["from"], "envelope.from"), to: str(env["to"], "envelope.to") });
}

function mailItem(value: unknown, where: string): MailItem {
  const raw = object(value, where);
  checkKeys(raw, { envelope: true, blobPath: true }, where);
  const item: MailItem = { envelope: envelope(raw["envelope"]) };
  const blobPath = raw["blobPath"];
  if (blobPath !== undefined) item.blobPath = str(blobPath, `${where}.blobPath`);
  return item;
}

function clientHello(raw: Record<string, unknown>): HelloFrame {
  checkKeys(raw, KEYS["hello:client"]!, "hello");
  const kind = raw["kind"];
  if (kind !== "main" && kind !== "sub") fail("hello.kind must be main or sub");
  return {
    t: "hello",
    token: str(raw["token"], "hello.token"),
    agent: str(raw["agent"], "hello.agent"),
    kind,
    sessionId: str(raw["sessionId"], "hello.sessionId"),
    pid: int(raw["pid"], "hello.pid", 0, MAX_PID),
  };
}

function daemonHello(raw: Record<string, unknown>): HelloReply {
  checkKeys(raw, KEYS["hello:daemon"]!, "hello");
  const reply: HelloReply = { t: "hello", ok: bool(raw["ok"], "hello.ok") };
  if (raw["close"] !== undefined) reply.close = bool(raw["close"], "hello.close");
  return reply;
}

function daemonStatus(raw: Record<string, unknown>): StatusFrame {
  checkKeys(raw, KEYS["status:daemon"]!, "status");
  const frame: StatusFrame = {
    t: "status",
    self: str(raw["self"], "status.self"),
    peers: strings(raw["peers"], "status.peers"),
    mode: mode(raw["mode"]),
    listen: str(raw["listen"], "status.listen"),
    connections: int(raw["connections"], "status.connections", 0, Number.MAX_SAFE_INTEGER),
    clients: int(raw["clients"], "status.clients", 0, Number.MAX_SAFE_INTEGER),
    pid: int(raw["pid"], "status.pid", 0, MAX_PID),
    startedAt: int(raw["startedAt"], "status.startedAt", 0, Number.MAX_SAFE_INTEGER),
  };
  if (raw["id"] !== undefined) frame.id = str(raw["id"], "status.id");
  return frame;
}

export function parseFrame(line: Buffer): IpcFrame {
  if (line.byteLength > IPC_MAX_FRAME_BYTES) fail("ipc frame too large");
  // parseJson rejects duplicate keys, deep nesting and syntax errors with a static detail.
  const root = object(parseJson(line.toString("utf8")), "frame");
  const tag = str(root["t"], "t");
  switch (tag) {
    case "hello":
      return root["ok"] === undefined ? clientHello(root) : daemonHello(root);
    case "say": {
      checkKeys(root, KEYS["say"]!, "say");
      const frame: SayFrame = { t: "say", to: str(root["to"], "say.to"), text: str(root["text"], "say.text") };
      if (!PEER_ID.test(frame.to)) fail("say.to is not a peer id");
      if (root["id"] !== undefined) frame.id = str(root["id"], "say.id");
      if (root["agent"] !== undefined) frame.agent = str(root["agent"], "say.agent");
      if (root["file"] !== undefined) frame.file = str(root["file"], "say.file");
      return frame;
    }
    case "ask": {
      checkKeys(root, KEYS["ask"]!, "ask");
      const frame: AskFrame = { t: "ask", to: str(root["to"], "ask.to"), text: str(root["text"], "ask.text") };
      if (!PEER_ID.test(frame.to)) fail("ask.to is not a peer id");
      if (root["id"] !== undefined) frame.id = str(root["id"], "ask.id");
      if (root["maxTokens"] !== undefined) frame.maxTokens = int(root["maxTokens"], "ask.maxTokens", 1, ASK_MAX_TOKENS_MAX);
      if (root["timeoutMs"] !== undefined) {
        frame.timeoutMs = int(root["timeoutMs"], "ask.timeoutMs", ASK_TIMEOUT_MIN_MS, ASK_TIMEOUT_MAX_MS);
      }
      return frame;
    }
    case "inbox":
    case "pull": {
      checkKeys(root, KEYS[tag]!, tag);
      const frame: InboxFrame | PullFrame = { t: tag, limit: int(root["limit"], `${tag}.limit`, 1, MAX_UNDELIVERED) };
      if (root["id"] !== undefined) frame.id = str(root["id"], `${tag}.id`);
      return frame;
    }
    case "stop": {
      checkKeys(root, KEYS["stop"]!, "stop");
      const frame: StopFrame = { t: "stop" };
      if (root["id"] !== undefined) frame.id = str(root["id"], "stop.id");
      return frame;
    }
    case "ping":
      checkKeys(root, KEYS["ping"]!, "ping");
      return { t: "ping" };
    case "delivered":
      checkKeys(root, KEYS["delivered"]!, "delivered");
      return { t: "delivered", ids: strings(root["ids"], "delivered.ids") };
    case "status":
      return root["self"] === undefined
        ? ((): StatusRequest => {
            checkKeys(root, KEYS["status:request"]!, "status");
            const frame: StatusRequest = { t: "status" };
            if (root["id"] !== undefined) frame.id = str(root["id"], "status.id");
            return frame;
          })()
        : daemonStatus(root);
    case "consent":
      checkKeys(root, KEYS["consent"]!, "consent");
      return { t: "consent", id: str(root["id"], "consent.id"), allow: bool(root["allow"], "consent.allow") };
    case "welcome":
      checkKeys(root, KEYS["welcome"]!, "welcome");
      return {
        t: "welcome",
        self: str(root["self"], "welcome.self"),
        peers: strings(root["peers"], "welcome.peers"),
        mode: mode(root["mode"]),
      };
    case "mail": {
      checkKeys(root, KEYS["mail"]!, "mail");
      const frame: MailFrame = { t: "mail", envelope: envelope(root["envelope"]) };
      if (root["blobPath"] !== undefined) frame.blobPath = str(root["blobPath"], "mail.blobPath");
      return frame;
    }
    case "ask.in": {
      checkKeys(root, KEYS["ask.in"]!, "ask.in");
      const sha = str(root["questionSha256"], "ask.in.questionSha256");
      if (!SHA256.test(sha)) fail("ask.in.questionSha256 is not a sha256 digest");
      const frame: AskInFrame = {
        t: "ask.in",
        id: str(root["id"], "ask.in.id"),
        from: str(root["from"], "ask.in.from"),
        node: str(root["node"], "ask.in.node"),
        maxTokens: int(root["maxTokens"], "ask.in.maxTokens", 1, ASK_MAX_TOKENS_MAX),
        consentRequired: bool(root["consentRequired"], "ask.in.consentRequired"),
        questionSha256: sha,
        question: str(root["question"], "ask.in.question"),
      };
      if (!PEER_ID.test(frame.from)) fail("ask.in.from is not a peer id");
      if (root["agent"] !== undefined) frame.agent = str(root["agent"], "ask.in.agent");
      return frame;
    }
    case "reply": {
      checkKeys(root, KEYS["reply"]!, "reply");
      const frame: ReplyFrame = { t: "reply", id: str(root["id"], "reply.id"), ok: bool(root["ok"], "reply.ok") };
      if (root["text"] !== undefined) frame.text = str(root["text"], "reply.text");
      if (root["code"] !== undefined) frame.code = code(root["code"], "reply.code");
      const outcome = root["outcome"];
      if (outcome !== undefined) {
        if (outcome !== "delivered" && outcome !== "duplicate" && outcome !== "pending" && outcome !== "rejected") {
          fail("reply.outcome is unknown");
        }
        frame.outcome = outcome;
      }
      return frame;
    }
    case "inbox.items": {
      checkKeys(root, KEYS["inbox.items"]!, "inbox.items");
      const items = root["items"];
      if (!Array.isArray(items)) fail("inbox.items.items must be an array");
      const frame: InboxItemsFrame = {
        t: "inbox.items",
        items: items.map((item, index) => mailItem(item, `inbox.items.items[${index}]`)),
        scanned: int(root["scanned"], "inbox.items.scanned", 0, Number.MAX_SAFE_INTEGER),
        truncated: bool(root["truncated"], "inbox.items.truncated"),
      };
      const skipped = root["skipped"];
      if (skipped !== undefined) {
        if (!Array.isArray(skipped)) fail("inbox.items.skipped must be an array");
        frame.skipped = skipped.map((entry, index) => {
          const raw = object(entry, `inbox.items.skipped[${index}]`);
          checkKeys(raw, { id: true, agent: true }, `inbox.items.skipped[${index}]`);
          return { id: str(raw["id"], "skipped.id"), agent: str(raw["agent"], "skipped.agent") };
        });
      }
      if (root["id"] !== undefined) frame.id = str(root["id"], "inbox.items.id");
      return frame;
    }
    case "error":
      checkKeys(root, KEYS["error"]!, "error");
      const frame: ErrorFrame = {
        t: "error",
        code: code(root["code"], "error.code"),
        message: str(root["message"], "error.message"),
      };
      if (root["id"] !== undefined) frame.id = str(root["id"], "error.id");
      return frame;
    default:
      return fail("unknown frame tag");
  }
}

/** `status` is a request without `self` and an answer with it. */
export function isDaemonStatus(frame: IpcFrame): frame is StatusFrame {
  return frame.t === "status" && "self" in frame;
}

/** The daemon only ever receives the client form of `hello`. */
export function isClientHello(frame: IpcFrame): frame is HelloFrame {
  return frame.t === "hello" && "token" in frame;
}

export function encodeIpcFrame(frame: IpcFrame): Buffer {
  return Buffer.from(`${JSON.stringify(frame)}\n`, "utf8");
}

/** JSONL splitter for the local socket; a line that cannot fit the IPC limit ends the connection. */
export class IpcReader {
  #chunks: Buffer[] = [];
  #pending = 0;

  feed(chunk: Buffer): Buffer[] {
    const lines: Buffer[] = [];
    let start = 0;
    for (let nl = chunk.indexOf(NEWLINE); nl !== -1; nl = chunk.indexOf(NEWLINE, start)) {
      const tail = Buffer.from(chunk.subarray(start, nl));
      const line = this.#chunks.length > 0 ? Buffer.concat([...this.#chunks, tail]) : tail;
      if (line.byteLength > IPC_MAX_FRAME_BYTES) throw new PeerBusError("bad_frame", "ipc frame too large");
      lines.push(line);
      this.#chunks = [];
      this.#pending = 0;
      start = nl + 1;
    }
    if (start < chunk.byteLength) {
      const tail = Buffer.from(chunk.subarray(start));
      if (this.#pending + tail.byteLength > IPC_MAX_FRAME_BYTES) {
        throw new PeerBusError("bad_frame", "ipc frame too large");
      }
      this.#chunks.push(tail);
      this.#pending += tail.byteLength;
    }
    return lines;
  }
}

const PIPE_PREFIX = "\\\\.\\pipe\\";

/** Windows named pipes are `\\.\pipe\...`; a forward-slash variant silently becomes a file path. */
export function assertIpcPath(path: string, platform: NodeJS.Platform): void {
  if (platform === "win32") {
    if (!path.startsWith(PIPE_PREFIX) || path.includes("/")) fail("ipc path must be a named pipe without forward slashes");
    return;
  }
  if (path.startsWith(PIPE_PREFIX)) fail("ipc path must not be a windows pipe name");
}
