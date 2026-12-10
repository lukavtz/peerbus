import { expect, test } from "bun:test";
import fc from "fast-check";
import {
  ASK_MAX_CONTEXT_BYTES,
  ASK_MAX_TOKENS_MAX,
  ASK_TIMEOUT_MAX_MS,
  ASK_TIMEOUT_MIN_MS,
  MAX_BLOB_BYTES,
  MAX_FRAME_BYTES,
} from "../../../src/protocol/limits.ts";
import { PEERBUS_CODES } from "../../../src/protocol/errors.ts";
import {
  ENVELOPE_KINDS,
  PEER_ID,
  validateEnvelope,
  type Envelope,
  type EnvelopeKind,
} from "../../../src/protocol/envelope.ts";
import { FrameReader, decodeFrame, encodeFrame } from "../../../src/protocol/frame.ts";

const RUNS = { numRuns: 100 };
const KEY = Buffer.alloc(32, 3);
const REPLY_KINDS = ["ack", "ask.reply", "ask.deny", "blob.ok", "blob.err", "blob.done", "error"] as const;

const peerId = fc.stringMatching(PEER_ID, { maxLength: 32 });
const agentId = fc.stringMatching(/^[a-z0-9][a-z0-9._-]{0,15}$/);
const ask = fc.record({
  maxTokens: fc.integer({ min: 1, max: ASK_MAX_TOKENS_MAX }),
  maxContextBytes: fc.integer({ min: 1, max: ASK_MAX_CONTEXT_BYTES }),
  timeoutMs: fc.integer({ min: ASK_TIMEOUT_MIN_MS, max: ASK_TIMEOUT_MAX_MS }),
});
const blob = fc.record({
  sha256: fc.stringMatching(/^[0-9a-f]{64}$/),
  size: fc.integer({ min: 1, max: MAX_BLOB_BYTES }),
  name: fc.stringMatching(/^[\x20-\x7e]{0,40}$/),
});

/** Only the fields the kind makes mandatory, so every present field is load-bearing. */
const minimal: fc.Arbitrary<Envelope> = fc
  .record({ kind: fc.constantFrom<EnvelopeKind>(...ENVELOPE_KINDS), from: peerId, to: peerId, id: fc.uuid() })
  .map(({ kind, from, to, id }) => {
    const env: Envelope = { id, kind, from, to, hop: 0 };
    if (kind === "say") env.agent = "main";
    if (kind === "ask") env.ask = { maxTokens: 1, maxContextBytes: 1, timeoutMs: ASK_TIMEOUT_MIN_MS };
    if (kind === "blob.get") env.blob = { sha256: "b".repeat(64), size: 1, name: "f" };
    if ((REPLY_KINDS as readonly string[]).includes(kind)) env.replyTo = "r0";
    return env;
  });

/** Every optional field the kind tolerates, filled at random. */
const full: fc.Arbitrary<Envelope> = fc
  .record({
    kind: fc.constantFrom<EnvelopeKind>(...ENVELOPE_KINDS),
    from: peerId,
    to: peerId,
    id: fc.uuid(),
    text: fc.option(fc.stringMatching(/^[\n\t !-~]{0,64}$/), { nil: undefined }),
    agent: fc.option(agentId, { nil: undefined }),
    replyTo: fc.option(fc.uuid(), { nil: undefined }),
    createdAt: fc.option(fc.integer({ min: 0, max: 2_000_000_000_000 }), { nil: undefined }),
    blob: fc.option(blob, { nil: undefined }),
    ask: fc.option(ask, { nil: undefined }),
    dup: fc.option(fc.boolean(), { nil: undefined }),
    ok: fc.option(fc.boolean(), { nil: undefined }),
    error: fc.option(
      fc.record({ code: fc.constantFrom(...PEERBUS_CODES), message: fc.string({ maxLength: 40 }) }),
      { nil: undefined },
    ),
  })
  .map((raw) => {
    const value: Record<string, unknown> = { hop: 0 };
    for (const [key, field] of Object.entries(raw)) if (field !== undefined) value[key] = field;
    const kind = value["kind"] as EnvelopeKind;
    if (kind === "say") value["agent"] ??= "main";
    if (kind === "inbox") delete value["agent"];
    if ((REPLY_KINDS as readonly string[]).includes(kind)) value["replyTo"] ??= "r0";
    if (kind === "blob.get") value["blob"] ??= { sha256: "b".repeat(64), size: 1, name: "f" };
    if (kind === "ask") value["ask"] ??= { maxTokens: 1, maxContextBytes: 1, timeoutMs: ASK_TIMEOUT_MIN_MS };
    return value as unknown as Envelope;
  });

function throws(run: () => unknown): boolean {
  try {
    run();
    return false;
  } catch {
    return true;
  }
}

test("arbitrary chunking reassembles exactly the input lines", () => {
  fc.assert(
    fc.property(
      fc.array(fc.stringMatching(/^[\x20-\x7e]{0,40}$/), { minLength: 1, maxLength: 6 }),
      fc.array(fc.nat(64), { minLength: 1, maxLength: 12 }),
      (lines, cuts) => {
        const stream = Buffer.from(lines.map((line) => `${line}\n`).join(""), "ascii");
        const reader = new FrameReader();
        const out: string[] = [];
        let offset = 0;
        for (const cut of cuts) {
          if (offset >= stream.byteLength) break;
          const end = Math.min(stream.byteLength, offset + cut);
          for (const line of reader.feed(stream.subarray(offset, end))) out.push(line.toString("ascii"));
          offset = end;
        }
        if (offset < stream.byteLength) {
          for (const line of reader.feed(stream.subarray(offset))) out.push(line.toString("ascii"));
        }
        expect(out).toEqual(lines);
        expect(reader.buffered).toBe(0);
      },
    ),
    RUNS,
  );
});

test("a line without a newline can never exceed the frame limit", () => {
  fc.assert(
    fc.property(
      fc.integer({ min: 0, max: MAX_FRAME_BYTES - 1 }),
      fc.integer({ min: 0, max: MAX_FRAME_BYTES }),
      (first, second) => {
        const reader = new FrameReader();
        expect(reader.feed(Buffer.alloc(first, 0x61))).toEqual([]);
        expect(reader.buffered).toBe(first);
        expect(throws(() => reader.feed(Buffer.alloc(second, 0x61)))).toBe(first + second > MAX_FRAME_BYTES - 1);
        expect(reader.buffered).toBeLessThanOrEqual(MAX_FRAME_BYTES - 1);
      },
    ),
    RUNS,
  );
  fc.assert(
    fc.property(fc.integer({ min: MAX_FRAME_BYTES, max: MAX_FRAME_BYTES + 64 }), (size) => {
      expect(throws(() => new FrameReader().feed(Buffer.alloc(size, 0x61)))).toBe(true);
    }),
    RUNS,
  );
});

test("mutating any single byte of a valid frame makes decodeFrame throw", () => {
  fc.assert(
    fc.property(full, fc.nat(), (env, seed) => {
      const frame = encodeFrame(env, KEY);
      const position = seed % frame.byteLength;
      const mutated = Buffer.from(frame);
      mutated[position] = (mutated[position]! + 1 + ((seed >>> 8) % 255)) & 0xff;
      expect(throws(() => decodeFrame(mutated, KEY))).toBe(true);
    }),
    RUNS,
  );
});

test("every single-byte mutation of one fixed frame is rejected", () => {
  const frame = encodeFrame(
    { id: "e1", kind: "say", from: "alpha", to: "beta", agent: "main", hop: 0, text: "hi" },
    KEY,
  );
  expect(decodeFrame(frame, KEY)).toEqual({
    id: "e1",
    kind: "say",
    from: "alpha",
    to: "beta",
    agent: "main",
    hop: 0,
    text: "hi",
  });
  for (let position = 0; position < frame.byteLength; position++) {
    for (let delta = 1; delta <= 255; delta++) {
      const mutated = Buffer.from(frame);
      mutated[position] = (mutated[position]! + delta) & 0xff;
      if (!throws(() => decodeFrame(mutated, KEY))) {
        throw new Error(`accepted a frame mutated at byte ${position} by ${delta}`);
      }
    }
  }
});

test("encode then decode is the identity for generated valid envelopes", () => {
  fc.assert(
    fc.property(full, (env) => {
      const decoded = decodeFrame(encodeFrame(env, KEY), KEY);
      expect(decoded).toEqual(env);
      expect(Object.keys(decoded).sort()).toEqual(Object.keys(env).sort());
    }),
    RUNS,
  );
  fc.assert(
    fc.property(minimal, (env) => {
      expect(decodeFrame(encodeFrame(env, KEY), KEY)).toEqual(env);
    }),
    RUNS,
  );
});

test("deleting any field of a valid envelope makes validateEnvelope throw", () => {
  fc.assert(
    fc.property(minimal, fc.nat(), (env, seed) => {
      const keys = Object.keys(env);
      const mutated: Record<string, unknown> = { ...env };
      delete mutated[keys[seed % keys.length]!];
      expect(throws(() => validateEnvelope(mutated, { from: env.from, to: env.to }))).toBe(true);
    }),
    RUNS,
  );
});

test("deleting an optional field keeps the envelope valid and drops the key", () => {
  const required: Record<string, readonly string[]> = {
    say: ["agent"],
    ask: ["ask"],
    "blob.get": ["blob"],
    ...Object.fromEntries(REPLY_KINDS.map((kind) => [kind, ["replyTo"]])),
  };
  const optionalKeys = (env: Envelope) => {
    const mandatory = ["id", "kind", "from", "to", "hop", ...(required[env.kind] ?? [])];
    return Object.keys(env).filter((key) => !mandatory.includes(key));
  };
  fc.assert(
    fc.property(
      full.filter((env) => optionalKeys(env).length > 0),
      fc.nat(),
      (env, seed) => {
        const optional = optionalKeys(env);
        const key = optional[seed % optional.length]!;
        const mutated: Record<string, unknown> = { ...env };
        delete mutated[key];
        const out = validateEnvelope(mutated, { from: env.from, to: env.to });
        expect(Object.keys(out)).not.toContain(key);
        expect({ ...out, [key]: (env as unknown as Record<string, unknown>)[key] }).toEqual(env);
      },
    ),
    RUNS,
  );
});

test("replacing any field of a valid envelope makes validateEnvelope throw", () => {
  const foreign: Record<string, unknown> = {
    id: 7,
    kind: "nope",
    from: "Alpha",
    to: "",
    agent: "Main",
    replyTo: 7,
    hop: 1,
    blob: "x",
    ask: "x",
  };
  fc.assert(
    fc.property(minimal, fc.nat(), (env, seed) => {
      const keys = Object.keys(env);
      const key = keys[seed % keys.length]!;
      const mutated: Record<string, unknown> = { ...env, [key]: foreign[key] ?? null };
      expect(throws(() => validateEnvelope(mutated, { from: env.from, to: env.to }))).toBe(true);
    }),
    RUNS,
  );
});

test("reply kinds without replyTo and unknown extra fields are rejected", () => {
  fc.assert(
    fc.property(fc.constantFrom<EnvelopeKind>(...REPLY_KINDS), peerId, peerId, fc.uuid(), (kind, from, to, id) => {
      const base = { id, kind, from, to, hop: 0 };
      expect(throws(() => validateEnvelope(base, { from, to }))).toBe(true);
      expect(throws(() => validateEnvelope({ ...base, replyTo: "r0", extra: 1 }, { from, to }))).toBe(true);
      expect(validateEnvelope({ ...base, replyTo: "r0" }, { from, to }).kind).toBe(kind);
    }),
    RUNS,
  );
});
