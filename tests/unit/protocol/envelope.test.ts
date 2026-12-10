import { expect, test } from "bun:test";
import {
  ASK_MAX_CONTEXT_BYTES,
  ASK_MAX_TOKENS_MAX,
  ASK_TIMEOUT_MAX_MS,
  ASK_TIMEOUT_MIN_MS,
  MAX_BLOB_BYTES,
  MAX_BLOB_NAME_BYTES,
  MAX_JSON_DEPTH,
  MAX_TEXT_BYTES,
} from "../../../src/protocol/limits.ts";
import { PEERBUS_CODES, PeerBusError } from "../../../src/protocol/errors.ts";
import { parseJson, validateEnvelope, type Envelope } from "../../../src/protocol/envelope.ts";

const EXPECT = { from: "alpha", to: "beta" };
const BASE: Envelope = { id: "e1", kind: "inbox", from: "alpha", to: "beta", hop: 0, text: "hello" };
const SHA = "a".repeat(64);

function accepts(over: Record<string, unknown> = {}, expectIds = EXPECT): Envelope {
  return validateEnvelope({ ...BASE, ...over }, expectIds);
}

function codeOf(value: unknown, expectIds = EXPECT): string {
  try {
    validateEnvelope(value, expectIds);
  } catch (error) {
    expect(error).toBeInstanceOf(PeerBusError);
    return (error as PeerBusError).code;
  }
  throw new Error("validateEnvelope accepted an invalid envelope");
}

function codeOfJson(source: string): string {
  try {
    parseJson(source);
  } catch (error) {
    expect(error).toBeInstanceOf(PeerBusError);
    return (error as PeerBusError).code;
  }
  throw new Error("parseJson accepted invalid json");
}

test("peer ids must match the id grammar", () => {
  const of = (from: string) => validateEnvelope({ ...BASE, from }, { from, to: "beta" });
  expect(of("a").from).toBe("a");
  expect(of("a-b9").from).toBe("a-b9");
  expect(of("0").from).toBe("0");
  expect(of("a".repeat(32)).from).toHaveLength(32);
  for (const from of ["", "-a", "A", "a_b", "a b", "a".repeat(33)]) {
    expect(codeOf({ ...BASE, from }, { from, to: "beta" })).toBe("bad_envelope");
  }
  for (const from of [7, null, undefined]) {
    expect(codeOf({ ...BASE, from })).toBe("bad_envelope");
  }
  expect(accepts({ to: "0" }, { from: "alpha", to: "0" }).to).toBe("0");
  expect(codeOf({ ...BASE, to: "Beta" }, { from: "alpha", to: "Beta" })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, to: "b".repeat(33) }, { from: "alpha", to: "b".repeat(33) })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, to: 7 })).toBe("bad_envelope");
});

test("from and to must equal the expected frame identity", () => {
  expect(accepts().from).toBe("alpha");
  expect(codeOf(BASE, { from: "gamma", to: "beta" })).toBe("bad_envelope");
  expect(codeOf(BASE, { from: "alpha", to: "gamma" })).toBe("bad_envelope");
});

test("agent must match the agent grammar", () => {
  expect(accepts({ kind: "say", agent: "main" }).agent).toBe("main");
  expect(accepts({ kind: "say", agent: "a.b_c-9" }).agent).toBe("a.b_c-9");
  expect(accepts({ kind: "say", agent: "a".repeat(64) }).agent).toHaveLength(64);
  for (const agent of ["", "Main", ".a", "a b", "a".repeat(65), 7, null]) {
    expect(codeOf({ ...BASE, kind: "say", agent })).toBe("bad_envelope");
  }
});

test("text must be a string within the byte limit and free of control characters", () => {
  expect(accepts({ text: "line\nnext\ttab" }).text).toBe("line\nnext\ttab");
  expect(accepts({ text: "" }).text).toBe("");
  expect(accepts({ text: "é".repeat(MAX_TEXT_BYTES / 2) }).text).toHaveLength(MAX_TEXT_BYTES / 2);
  expect(accepts({ text: "a".repeat(MAX_TEXT_BYTES) }).text).toHaveLength(MAX_TEXT_BYTES);
  expect(codeOf({ ...BASE, text: "a".repeat(MAX_TEXT_BYTES + 1) })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, text: "é".repeat(MAX_TEXT_BYTES / 2 + 1) })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, text: 7 })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, text: null })).toBe("bad_envelope");
  for (const ch of ["\u0000", "\u0007", "\u0008", "\u000b", "\u001f", "\u007f", "\u0085", "\u009f"]) {
    expect(codeOf({ ...BASE, text: `x${ch}y` })).toBe("bad_envelope");
  }
});

test("hop must be zero", () => {
  expect(accepts().hop).toBe(0);
  expect(codeOf({ ...BASE, hop: 1 })).toBe("unsupported");
  expect(codeOf({ ...BASE, hop: -1 })).toBe("unsupported");
  expect(codeOf({ ...BASE, hop: "0" })).toBe("unsupported");
  expect(codeOf({ ...BASE, hop: undefined })).toBe("unsupported");
});

test("blob fields are shape-checked", () => {
  const blob = { sha256: SHA, size: 1, name: "report.txt" };
  expect(accepts({ blob }).blob).toEqual(blob);
  expect(accepts({ blob: { ...blob, size: MAX_BLOB_BYTES } }).blob?.size).toBe(MAX_BLOB_BYTES);
  expect(accepts({ blob: { ...blob, name: "n".repeat(MAX_BLOB_NAME_BYTES) } }).blob?.name).toHaveLength(
    MAX_BLOB_NAME_BYTES,
  );
  expect(accepts({ blob: { ...blob, name: "é".repeat(127) } }).blob?.name).toHaveLength(127);
  expect(codeOf({ ...BASE, blob: { ...blob, sha256: "A".repeat(64) } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, sha256: "a".repeat(63) } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, sha256: "z".repeat(64) } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, sha256: 7 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, sha256: "" } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, size: 0 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, size: MAX_BLOB_BYTES + 1 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, size: 1.5 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, size: "1" } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, name: "n".repeat(MAX_BLOB_NAME_BYTES + 1) } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, name: "é".repeat(128) } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, name: 7 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, name: null } })).toBe("bad_envelope");
  expect(accepts({ blob: { ...blob, name: "" } }).blob?.name).toBe("");
  expect(codeOf({ ...BASE, blob: { ...blob, extra: 1 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { ...blob, ["__proto__"]: 1 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: [] })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: "x" })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, blob: { sha256: SHA, size: 1 } })).toBe("bad_envelope");
});

test("ask limits are shape-checked", () => {
  const ask = { maxTokens: 1, maxContextBytes: 1, timeoutMs: ASK_TIMEOUT_MIN_MS };
  expect(accepts({ kind: "ask", ask }).ask).toEqual(ask);
  const max = {
    maxTokens: ASK_MAX_TOKENS_MAX,
    maxContextBytes: ASK_MAX_CONTEXT_BYTES,
    timeoutMs: ASK_TIMEOUT_MAX_MS,
  };
  expect(accepts({ kind: "ask", ask: max }).ask).toEqual(max);
  expect(codeOf({ ...BASE, kind: "ask", ask: { ...ask, maxTokens: 0 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "ask", ask: { ...ask, maxTokens: ASK_MAX_TOKENS_MAX + 1 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "ask", ask: { ...ask, maxTokens: 1.5 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "ask", ask: { ...ask, maxTokens: "1" } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "ask", ask: { ...ask, maxContextBytes: 0 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "ask", ask: { ...ask, maxContextBytes: ASK_MAX_CONTEXT_BYTES + 1 } })).toBe(
    "bad_envelope",
  );
  expect(codeOf({ ...BASE, kind: "ask", ask: { ...ask, timeoutMs: ASK_TIMEOUT_MIN_MS - 1 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "ask", ask: { ...ask, timeoutMs: ASK_TIMEOUT_MAX_MS + 1 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "ask", ask: { ...ask, extra: 1 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "ask", ask: { ...ask, ["constructor"]: 1 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "ask", ask: [] })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "ask", ask: { maxTokens: 1, maxContextBytes: 1 } })).toBe("bad_envelope");
});

test("say requires agent and inbox forbids it", () => {
  expect(accepts({ kind: "say", agent: "main" }).kind).toBe("say");
  expect(codeOf({ ...BASE, kind: "say" })).toBe("bad_envelope");
  expect(accepts({ kind: "inbox" }).agent).toBeUndefined();
  expect(codeOf({ ...BASE, kind: "inbox", agent: "main" })).toBe("bad_envelope");
});

test("reply kinds require replyTo", () => {
  for (const kind of ["ack", "ask.reply", "ask.deny", "blob.ok", "blob.err", "blob.done", "error"]) {
    expect(accepts({ kind, replyTo: "e0" }).replyTo).toBe("e0");
    expect(codeOf({ ...BASE, kind })).toBe("bad_envelope");
  }
  expect(codeOf({ ...BASE, kind: "ack", replyTo: 7 })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "ack", replyTo: "" })).toBe("bad_envelope");
});

test("blob.get requires blob and ask requires ask", () => {
  const blob = { sha256: SHA, size: 1, name: "f" };
  expect(accepts({ kind: "blob.get", blob }).kind).toBe("blob.get");
  expect(codeOf({ ...BASE, kind: "blob.get" })).toBe("bad_envelope");
  const ask = { maxTokens: 1, maxContextBytes: 1, timeoutMs: ASK_TIMEOUT_MIN_MS };
  expect(accepts({ kind: "ask", ask }).kind).toBe("ask");
  expect(codeOf({ ...BASE, kind: "ask" })).toBe("bad_envelope");
});

test("unknown fields and unknown kinds are rejected", () => {
  expect(codeOf({ ...BASE, extra: 1 })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, ts: 1 })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "say.hello" })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "SAY", agent: "main" })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: 7 })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, kind: "" })).toBe("bad_envelope");
});

test("prototype-polluting keys are rejected before any field is read", () => {
  for (const key of ["__proto__", "constructor", "prototype"]) {
    const raw = `{"id":"e1","kind":"inbox","from":"alpha","to":"beta","hop":0,"${key}":{"polluted":true}}`;
    expect(codeOf(parseJson(raw))).toBe("bad_envelope");
    expect(codeOf({ ...BASE, [key]: 1 })).toBe("bad_envelope");
  }
  expect(({} as Record<string, unknown>)["polluted"]).toBeUndefined();
});

test("only plain objects are accepted", () => {
  for (const value of [null, [], "envelope", 7, true, new Date(), new (class {})()]) {
    expect(codeOf(value)).toBe("bad_envelope");
  }
  expect(validateEnvelope(Object.assign(Object.create(null), BASE), EXPECT)).toEqual(BASE);
});

test("scalar optional fields keep their type", () => {
  const full = accepts({
    kind: "ack",
    replyTo: "e0",
    createdAt: 1_700_000_000_000,
    dup: true,
    ok: false,
    error: { code: "spool_full", message: "spool full" },
  });
  expect(full.createdAt).toBe(1_700_000_000_000);
  expect(full.dup).toBe(true);
  expect(full.ok).toBe(false);
  expect(full.error).toEqual({ code: "spool_full", message: "spool full" });
  expect(codeOf({ ...BASE, createdAt: "1" })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, dup: 1 })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, ok: "false" })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, error: { code: "nope", message: "m" } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, error: { code: 7, message: "m" } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, error: { code: "timeout" } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, error: { code: "timeout", message: 7 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, error: { code: "timeout", message: null } })).toBe("bad_envelope");
  expect(accepts({ kind: "error", replyTo: "e0", error: { code: "timeout", message: "" } }).error?.message).toBe("");
  expect(codeOf({ ...BASE, error: { code: "timeout", message: "m", extra: 1 } })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, error: [] })).toBe("bad_envelope");
  for (const code of PEERBUS_CODES) {
    expect(accepts({ kind: "error", replyTo: "e0", error: { code, message: "m" } }).error?.code).toBe(code);
  }
});

test("id must be a non-empty string", () => {
  expect(codeOf({ ...BASE, id: "" })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, id: 7 })).toBe("bad_envelope");
  expect(codeOf({ ...BASE, id: null })).toBe("bad_envelope");
});

test("the result is frozen and carries only known fields", () => {
  const out = accepts();
  expect(Object.isFrozen(out)).toBe(true);
  expect(Object.keys(out).sort()).toEqual(["from", "hop", "id", "kind", "text", "to"]);
});

test("parseJson rejects duplicate keys at any depth", () => {
  expect(codeOfJson('{"a":1,"a":2}')).toBe("bad_envelope");
  expect(codeOfJson('{"a":{"b":1,"b":2}}')).toBe("bad_envelope");
  expect(parseJson('{"a":1,"b":{"c":2},"c":3}')).toEqual({ a: 1, b: { c: 2 }, c: 3 });
  expect(codeOfJson('{"a":1,"b":{"c":2},"a":3}')).toBe("bad_envelope");
  expect(codeOfJson('{"a":1,"\\u0061":2}')).toBe("bad_envelope");
  expect(parseJson('{"a\\u0041":1,"b":"c:d","d":[1,{"e":"f"}]}')).toEqual({ aA: 1, b: "c:d", d: [1, { e: "f" }] });
});

test("parseJson enforces the nesting depth", () => {
  const nest = (n: number) => "[".repeat(n) + "]".repeat(n);
  expect(parseJson(nest(MAX_JSON_DEPTH))).toEqual(JSON.parse(nest(MAX_JSON_DEPTH)));
  expect(codeOfJson(nest(MAX_JSON_DEPTH + 1))).toBe("bad_envelope");
  expect(codeOfJson(`{"a":${nest(MAX_JSON_DEPTH + 1)}}`)).toBe("bad_envelope");
});

test("parseJson rejects invalid json", () => {
  for (const source of ["", "{", "nope", '{"a":1,}', '"a":1', '{"a\\q":1}', '{"a":"unterminated}']) {
    expect(codeOfJson(source)).toBe("bad_envelope");
  }
  expect(parseJson('{"a":"\\\\","b":"\\""}')).toEqual({ a: "\\", b: '"' });
});
