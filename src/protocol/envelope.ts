import {
  ASK_MAX_CONTEXT_BYTES,
  ASK_MAX_TOKENS_MAX,
  ASK_TIMEOUT_MAX_MS,
  ASK_TIMEOUT_MIN_MS,
  MAX_BLOB_BYTES,
  MAX_BLOB_NAME_BYTES,
  MAX_JSON_DEPTH,
  MAX_TEXT_BYTES,
} from "./limits.ts";
import { PEERBUS_CODES, PeerBusError, type PeerBusCode } from "./errors.ts";

export const ENVELOPE_KINDS = [
  "say",
  "inbox",
  "ask",
  "ask.reply",
  "ask.deny",
  "ack",
  "blob.get",
  "blob.ok",
  "blob.err",
  "blob.done",
  "error",
] as const;

export type EnvelopeKind = (typeof ENVELOPE_KINDS)[number];

export interface Envelope {
  id: string; // crypto.randomUUID()
  kind: EnvelopeKind;
  from: string; // peer id
  to: string; // peer id
  agent?: string; // agent name on the receiving machine; absent means inbox
  text?: string;
  replyTo?: string; // id of the envelope being answered
  hop: number; // always 0 in v1
  createdAt?: number; // informational ms; never used for ordering, dedup or freshness
  blob?: { sha256: string; size: number; name: string };
  ask?: { maxTokens: number; maxContextBytes: number; timeoutMs: number };
  dup?: boolean; // ack only: the envelope was already accepted
  ok?: boolean;
  error?: { code: PeerBusCode; message: string };
}

export const PEER_ID = /^[a-z0-9][a-z0-9-]{0,31}$/;

const AGENT_ID = /^[a-z0-9][a-z0-9._-]{0,63}$/;
const SHA256 = /^[0-9a-f]{64}$/;
const CONTROL = /[\u0000-\u0008\u000B-\u001F\u007F-\u009F]/; // every control character but \n and \t

const REPLY_KINDS: Record<string, true> = {
  ack: true,
  "ask.reply": true,
  "ask.deny": true,
  "blob.ok": true,
  "blob.err": true,
  "blob.done": true,
  error: true,
};
const FORBIDDEN_KEYS: Readonly<Record<string, boolean>> = {
  ["__proto__"]: true,
  constructor: true,
  prototype: true,
};
const ENVELOPE_KEYS: Record<string, true> = {
  id: true,
  kind: true,
  from: true,
  to: true,
  agent: true,
  text: true,
  replyTo: true,
  hop: true,
  createdAt: true,
  blob: true,
  ask: true,
  dup: true,
  ok: true,
  error: true,
};
const BLOB_KEYS: Record<string, true> = { sha256: true, size: true, name: true };
const ASK_KEYS: Record<string, true> = { maxTokens: true, maxContextBytes: true, timeoutMs: true };
const ERROR_KEYS: Record<string, true> = { code: true, message: true };

function fail(detail: string): never {
  throw new PeerBusError("bad_envelope", detail);
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function checkKeys(value: Record<string, unknown>, allowed: Readonly<Record<string, true>>, where: string): void {
  for (const key of Object.keys(value)) {
    if (FORBIDDEN_KEYS[key] === true) fail(`${where}: forbidden key`);
    if (allowed[key] !== true) fail(`${where}: unknown field`);
  }
}

function str(value: unknown, where: string): string {
  if (typeof value !== "string" || value.length === 0) fail(`${where} must be a non-empty string`);
  return value;
}

function int(value: unknown, where: string, min: number, max: number): number {
  if (typeof value !== "number" || !Number.isInteger(value) || value < min || value > max) {
    fail(`${where} out of range`);
  }
  return value;
}

/**
 * JSON.parse keeps only the last of duplicate keys and no reviver can see the others,
 * so the raw text is scanned for nesting depth and duplicate object keys before parsing.
 */
export function parseJson(source: string): unknown {
  const scopes: Set<string>[] = [];
  let depth = 0;
  let open = false;
  let escaped = false;
  let tokenStart = 0;
  let tokenEnd = 0;
  for (let i = 0; i < source.length; i++) {
    const ch = source[i]!;
    if (open) {
      if (escaped) escaped = false;
      else if (ch === "\\") escaped = true;
      else if (ch === '"') {
        open = false;
        tokenEnd = i;
      }
      continue;
    }
    if (ch === '"') {
      open = true;
      escaped = false;
      tokenStart = i + 1;
    } else if (ch === "{" || ch === "[") {
      if (++depth > MAX_JSON_DEPTH) fail("json too deep");
      if (ch === "{") scopes.push(new Set());
    } else if (ch === "}" || ch === "]") {
      depth--;
      if (ch === "}") scopes.pop();
    } else if (ch === ":" && scopes.length > 0) {
      const scope = scopes[scopes.length - 1]!;
      const raw = source.slice(tokenStart, tokenEnd);
      const key = raw.includes("\\") ? unescapeKey(raw) : raw;
      if (scope.has(key)) fail("duplicate key");
      scope.add(key);
    }
  }
  try {
    return JSON.parse(source);
  } catch {
    fail("invalid json");
  }
}

function unescapeKey(raw: string): string {
  try {
    return JSON.parse(`"${raw}"`) as string;
  } catch {
    fail("invalid json");
  }
}

export function validateEnvelope(value: unknown, expect: { from: string; to: string }): Envelope {
  if (!isPlainObject(value)) fail("envelope must be a plain object");
  checkKeys(value, ENVELOPE_KEYS, "envelope");

  const id = str(value["id"], "id");
  const from = str(value["from"], "from");
  const to = str(value["to"], "to");
  if (!PEER_ID.test(from) || !PEER_ID.test(to)) fail("bad peer id");
  if (from !== expect.from || to !== expect.to) fail("peer mismatch");
  const kind = str(value["kind"], "kind");
  if (!(ENVELOPE_KINDS as readonly string[]).includes(kind)) fail("unknown kind");
  if (value["hop"] !== 0) throw new PeerBusError("unsupported", "relay is not supported");

  let agent: string | undefined;
  const rawAgent = value["agent"];
  if (rawAgent !== undefined) {
    if (typeof rawAgent !== "string" || !AGENT_ID.test(rawAgent)) fail("bad agent");
    agent = rawAgent;
  }

  let text: string | undefined;
  const rawText = value["text"];
  if (rawText !== undefined) {
    if (typeof rawText !== "string") fail("text must be a string");
    if (Buffer.byteLength(rawText, "utf8") > MAX_TEXT_BYTES) fail("text too large");
    if (CONTROL.test(rawText)) fail("control character in text");
    text = rawText;
  }

  const replyTo = value["replyTo"] === undefined ? undefined : str(value["replyTo"], "replyTo");

  let createdAt: number | undefined;
  const rawCreatedAt = value["createdAt"];
  if (rawCreatedAt !== undefined) {
    if (typeof rawCreatedAt !== "number") fail("createdAt must be a number");
    createdAt = rawCreatedAt;
  }

  let dup: boolean | undefined;
  const rawDup = value["dup"];
  if (rawDup !== undefined) {
    if (typeof rawDup !== "boolean") fail("dup must be a boolean");
    dup = rawDup;
  }

  let ok: boolean | undefined;
  const rawOk = value["ok"];
  if (rawOk !== undefined) {
    if (typeof rawOk !== "boolean") fail("ok must be a boolean");
    ok = rawOk;
  }

  let blob: Envelope["blob"];
  const rawBlob = value["blob"];
  if (rawBlob !== undefined) {
    if (!isPlainObject(rawBlob)) fail("blob must be an object");
    checkKeys(rawBlob, BLOB_KEYS, "blob");
    const sha256 = str(rawBlob["sha256"], "blob.sha256");
    if (!SHA256.test(sha256)) fail("bad blob.sha256");
    const name = rawBlob["name"];
    if (typeof name !== "string") fail("blob.name must be a string");
    if (Buffer.byteLength(name, "utf8") > MAX_BLOB_NAME_BYTES) fail("blob.name too long");
    blob = { sha256, size: int(rawBlob["size"], "blob.size", 1, MAX_BLOB_BYTES), name };
  }

  let ask: Envelope["ask"];
  const rawAsk = value["ask"];
  if (rawAsk !== undefined) {
    if (!isPlainObject(rawAsk)) fail("ask must be an object");
    checkKeys(rawAsk, ASK_KEYS, "ask");
    ask = {
      maxTokens: int(rawAsk["maxTokens"], "ask.maxTokens", 1, ASK_MAX_TOKENS_MAX),
      maxContextBytes: int(rawAsk["maxContextBytes"], "ask.maxContextBytes", 1, ASK_MAX_CONTEXT_BYTES),
      timeoutMs: int(rawAsk["timeoutMs"], "ask.timeoutMs", ASK_TIMEOUT_MIN_MS, ASK_TIMEOUT_MAX_MS),
    };
  }

  let error: Envelope["error"];
  const rawError = value["error"];
  if (rawError !== undefined) {
    if (!isPlainObject(rawError)) fail("error must be an object");
    checkKeys(rawError, ERROR_KEYS, "error");
    const code = str(rawError["code"], "error.code");
    if (!(PEERBUS_CODES as readonly string[]).includes(code)) fail("unknown error code");
    const message = rawError["message"];
    if (typeof message !== "string") fail("error.message must be a string");
    error = { code: code as PeerBusCode, message };
  }

  if (kind === "say" && agent === undefined) fail("say requires agent");
  if (kind === "inbox" && agent !== undefined) fail("inbox forbids agent");
  if (REPLY_KINDS[kind] === true && replyTo === undefined) fail(`${kind} requires replyTo`);
  if (kind === "blob.get" && blob === undefined) fail("blob.get requires blob");
  if (kind === "ask" && ask === undefined) fail("ask requires ask");

  const envelope: Envelope = { id, kind: kind as EnvelopeKind, from, to, hop: 0 };
  if (agent !== undefined) envelope.agent = agent;
  if (text !== undefined) envelope.text = text;
  if (replyTo !== undefined) envelope.replyTo = replyTo;
  if (createdAt !== undefined) envelope.createdAt = createdAt;
  if (blob !== undefined) envelope.blob = blob;
  if (ask !== undefined) envelope.ask = ask;
  if (dup !== undefined) envelope.dup = dup;
  if (ok !== undefined) envelope.ok = ok;
  if (error !== undefined) envelope.error = error;
  return Object.freeze(envelope);
}
