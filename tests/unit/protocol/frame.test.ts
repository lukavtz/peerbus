import { expect, test } from "bun:test";
import { createHmac } from "node:crypto";
import { MAX_ENVELOPE_BYTES, MAX_FRAME_BYTES, MAX_TEXT_BYTES } from "../../../src/protocol/limits.ts";
import { PeerBusError, type PeerBusCode } from "../../../src/protocol/errors.ts";
import type { Envelope } from "../../../src/protocol/envelope.ts";
import { FrameReader, decodeFrame, encodeFrame } from "../../../src/protocol/frame.ts";

const KEY = Buffer.alloc(32, 7);
const OTHER_KEY = Buffer.alloc(32, 9);
const ENV: Envelope = { id: "e1", kind: "say", from: "alpha", to: "beta", agent: "main", hop: 0, text: "hi" };

function codeOf(run: () => unknown): PeerBusCode {
  try {
    run();
  } catch (error) {
    expect(error).toBeInstanceOf(PeerBusError);
    return (error as PeerBusError).code;
  }
  throw new Error("expected a PeerBusError");
}

function frame(fields: string[], key = KEY): Buffer {
  const [, from, to, , body] = fields as [string, string, string, string, string];
  const mac = createHmac("sha256", key).update(`${from} ${to} ${body}`, "ascii").digest("base64url");
  return Buffer.from(`${fields.slice(0, 3).join(" ")} ${mac} ${body}\n`, "ascii");
}

test("encodeFrame produces a five-field frame whose MAC covers from, to and body", () => {
  const line = encodeFrame(ENV, KEY);
  expect(line[line.byteLength - 1]).toBe(0x0a);
  const text = line.toString("ascii");
  const [version, from, to, mac, body, ...rest] = text.slice(0, -1).split(" ");
  expect(rest).toEqual([]);
  expect(version).toBe("PB/1");
  expect(from).toBe("alpha");
  expect(to).toBe("beta");
  expect(Buffer.from(mac!, "base64url")).toHaveLength(32);
  expect(JSON.parse(Buffer.from(body!, "base64url").toString("utf8"))).toEqual(ENV);
  const expected = createHmac("sha256", KEY).update(`${from} ${to} ${body}`, "ascii").digest();
  expect(Buffer.from(mac!, "base64url").equals(expected)).toBe(true);
  expect(text.includes("ts")).toBe(false);
  expect(text.includes("nonce")).toBe(false);
});

test("round trip is identity, with or without the trailing newline", () => {
  const line = encodeFrame(ENV, KEY);
  expect(decodeFrame(line, KEY)).toEqual(ENV);
  expect(decodeFrame(line.subarray(0, -1), KEY)).toEqual(ENV);
  expect(Object.isFrozen(decodeFrame(line, KEY))).toBe(true);
});

test("encodeFrame validates the envelope before serializing", () => {
  expect(codeOf(() => encodeFrame({ ...ENV, hop: 1 }, KEY))).toBe("unsupported");
  const { agent: _agent, ...sayWithoutAgent } = ENV;
  expect(codeOf(() => encodeFrame(sayWithoutAgent, KEY))).toBe("bad_envelope");
  expect(codeOf(() => encodeFrame({ ...ENV, from: "Alpha" }, KEY))).toBe("bad_envelope");
  expect(codeOf(() => encodeFrame({ ...ENV, id: "x".repeat(MAX_ENVELOPE_BYTES) }, KEY))).toBe("bad_envelope");
});

test("a wrong key or a tampered MAC is bad_mac", () => {
  const line = encodeFrame(ENV, KEY);
  expect(codeOf(() => decodeFrame(line, OTHER_KEY))).toBe("bad_mac");
  const fields = line.toString("ascii").slice(0, -1).split(" ");
  const flipped = Buffer.from(fields[3]!, "base64url");
  flipped[0] = flipped[0]! ^ 0xff;
  fields[3] = flipped.toString("base64url");
  expect(codeOf(() => decodeFrame(Buffer.from(fields.join(" "), "ascii"), KEY))).toBe("bad_mac");
});

test("a MAC of the wrong length is bad_mac, not a timingSafeEqual throw", () => {
  const line = encodeFrame(ENV, KEY);
  const fields = line.toString("ascii").slice(0, -1).split(" ");
  fields[3] = fields[3]!.slice(0, 40);
  expect(codeOf(() => decodeFrame(Buffer.from(fields.join(" "), "ascii"), KEY))).toBe("bad_mac");
  fields[3] = "AAAA";
  expect(codeOf(() => decodeFrame(Buffer.from(fields.join(" "), "ascii"), KEY))).toBe("bad_mac");
});

test("a MAC field with stray base64url bits is bad_frame", () => {
  const line = encodeFrame(ENV, KEY);
  const fields = line.toString("ascii").slice(0, -1).split(" ");
  fields[3] = `${fields[3]!.slice(0, 42)}B`;
  expect(codeOf(() => decodeFrame(Buffer.from(fields.join(" "), "ascii"), KEY))).toBe("bad_frame");
});

test("wrong field count, version or field shape is bad_frame", () => {
  const line = encodeFrame(ENV, KEY);
  const text = line.toString("ascii").slice(0, -1);
  const fields = text.split(" ");
  expect(codeOf(() => decodeFrame(Buffer.from(`${text} extra\n`), KEY))).toBe("bad_frame");
  expect(codeOf(() => decodeFrame(Buffer.from(fields.slice(0, 4).join(" ")), KEY))).toBe("bad_frame");
  expect(codeOf(() => decodeFrame(Buffer.from(""), KEY))).toBe("bad_frame");
  expect(codeOf(() => decodeFrame(Buffer.from(`${text}  \n`), KEY))).toBe("bad_frame");
  expect(codeOf(() => decodeFrame(frame(["PB/2", "alpha", "beta", "", fields[4]!]), KEY))).toBe("bad_frame");
  expect(codeOf(() => decodeFrame(frame(["PB/1", "Alpha", "beta", "", fields[4]!]), KEY))).toBe("bad_frame");
  expect(codeOf(() => decodeFrame(frame(["PB/1", "alpha", "be ta", "", fields[4]!]), KEY))).toBe("bad_frame");
  expect(codeOf(() => decodeFrame(frame(["PB/1", "alpha", "Beta", "", fields[4]!]), KEY))).toBe("bad_frame");
  expect(codeOf(() => decodeFrame(frame(["PB/1", "alpha", "beta", "", "not base64!"]), KEY))).toBe("bad_frame");
  // "AB" decodes to one byte whose canonical base64url is "AA": the field is ambiguous, not malformed.
  expect(codeOf(() => decodeFrame(frame(["PB/1", "alpha", "beta", "", "AB"]), KEY))).toBe("bad_frame");
  const mac = fields[3]!;
  expect(codeOf(() => decodeFrame(Buffer.from(`${fields.slice(0, 3).join(" ")} not!base64 ${fields[4]!}`), KEY))).toBe(
    "bad_frame",
  );
  expect(codeOf(() => decodeFrame(Buffer.from(`${fields.slice(0, 3).join(" ")} ${mac.slice(0, 42)}B ${fields[4]!}`), KEY))).toBe(
    "bad_frame",
  );
});

test("a line longer than the frame limit is bad_frame", () => {
  const body = "A".repeat(MAX_FRAME_BYTES);
  const line = frame(["PB/1", "alpha", "beta", "", body]);
  expect(line.byteLength).toBeGreaterThan(MAX_FRAME_BYTES);
  expect(codeOf(() => decodeFrame(line, KEY))).toBe("bad_frame");
  expect(codeOf(() => decodeFrame(Buffer.alloc(MAX_FRAME_BYTES + 1, 0x41), KEY))).toBe("bad_frame");
});

test("an authenticated body that is not a valid envelope is bad_envelope", () => {
  const body = (value: unknown) => Buffer.from(JSON.stringify(value), "utf8").toString("base64url");
  expect(codeOf(() => decodeFrame(frame(["PB/1", "alpha", "beta", "", "bm90anNvbg"]), KEY))).toBe("bad_envelope");
  expect(codeOf(() => decodeFrame(frame(["PB/1", "alpha", "beta", "", "W10"]), KEY))).toBe("bad_envelope");
  expect(codeOf(() => decodeFrame(frame(["PB/1", "alpha", "beta", "", body({ ...ENV, to: "gamma" })]), KEY))).toBe(
    "bad_envelope",
  );
  expect(codeOf(() => decodeFrame(frame(["PB/1", "alpha", "beta", "", body({ ...ENV, hop: 1 })]), KEY))).toBe(
    "unsupported",
  );
  expect(
    codeOf(() =>
      decodeFrame(frame(["PB/1", "alpha", "beta", "", body({ ...ENV, text: "x".repeat(MAX_TEXT_BYTES + 1) })]), KEY),
    ),
  ).toBe("bad_envelope");
  const oversized = frame(["PB/1", "alpha", "beta", "", body({ ...ENV, id: "x".repeat(MAX_ENVELOPE_BYTES) })]);
  expect(oversized.byteLength).toBeLessThanOrEqual(MAX_FRAME_BYTES);
  expect(codeOf(() => decodeFrame(oversized, KEY))).toBe("bad_envelope");
});

test("errors never carry the body", () => {
  const secret = "TOP-SECRET-PAYLOAD";
  const body = Buffer.from(JSON.stringify({ ...ENV, text: secret }), "utf8").toString("base64url");
  for (const run of [
    () => decodeFrame(frame(["PB/1", "alpha", "beta", "", body]), OTHER_KEY),
    () => decodeFrame(frame(["PB/1", "alpha", "beta", "", body], OTHER_KEY), KEY),
    () => decodeFrame(frame(["PB/1", "alpha", "beta", "", body.slice(0, -2) + "AA"]), OTHER_KEY),
  ]) {
    try {
      run();
      throw new Error("expected a PeerBusError");
    } catch (error) {
      const e = error as PeerBusError;
      expect(e.message).not.toContain(secret);
      expect(e.message).not.toContain(body);
      expect(e.detail ?? "").not.toContain(secret);
      expect(e.detail ?? "").not.toContain(body);
    }
  }
});

test("FrameReader emits complete lines and buffers the tail", () => {
  const reader = new FrameReader();
  expect(reader.buffered).toBe(0);
  expect(reader.feed(Buffer.from("a\nbb\nc"))).toEqual([Buffer.from("a"), Buffer.from("bb")]);
  expect(reader.buffered).toBe(1);
  expect(reader.feed(Buffer.from("cc\n"))).toEqual([Buffer.from("ccc")]);
  expect(reader.buffered).toBe(0);
  expect(reader.feed(Buffer.from("\n"))).toEqual([Buffer.from("")]);
  expect(reader.feed(Buffer.from(""))).toEqual([]);
});

test("FrameReader reassembles across arbitrary chunk boundaries", () => {
  const first = encodeFrame(ENV, KEY);
  const second = encodeFrame({ ...ENV, id: "e2", text: "again" }, KEY);
  const stream = Buffer.concat([first, second]);
  for (const size of [1, 2, 3, 7, 16, 64, 100, stream.byteLength - 1, stream.byteLength]) {
    const reader = new FrameReader();
    const out: Buffer[] = [];
    for (let i = 0; i < stream.byteLength; i += size) out.push(...reader.feed(stream.subarray(i, i + size)));
    expect(out.map((line) => line.toString("ascii"))).toEqual([
      first.toString("ascii").slice(0, -1),
      second.toString("ascii").slice(0, -1),
    ]);
    expect(reader.buffered).toBe(0);
  }
});

test("FrameReader reset drops the partial line", () => {
  const reader = new FrameReader();
  expect(reader.feed(Buffer.from("partial"))).toEqual([]);
  expect(reader.buffered).toBe(7);
  reader.reset();
  expect(reader.buffered).toBe(0);
  expect(reader.feed(Buffer.from("x\n"))).toEqual([Buffer.from("x")]);
});

test("FrameReader throws once a line cannot fit the frame limit", () => {
  const reader = new FrameReader();
  const fits = "a".repeat(MAX_FRAME_BYTES - 1);
  expect(reader.feed(Buffer.from(`${fits}\n`))).toEqual([Buffer.from(fits)]);
  expect(codeOf(() => reader.feed(Buffer.from(`${fits}a\n`)))).toBe("bad_frame");

  const slow = new FrameReader();
  expect(slow.feed(Buffer.alloc(MAX_FRAME_BYTES - 1, 0x61))).toEqual([]);
  expect(slow.buffered).toBe(MAX_FRAME_BYTES - 1);
  expect(codeOf(() => slow.feed(Buffer.from("a")))).toBe("bad_frame");

  const joined = new FrameReader();
  expect(joined.feed(Buffer.alloc(MAX_FRAME_BYTES - 1, 0x61))).toEqual([]);
  expect(codeOf(() => joined.feed(Buffer.from("a\n")))).toBe("bad_frame");

  const drip = new FrameReader();
  for (let i = 0; i < MAX_FRAME_BYTES - 1; i++) {
    expect(drip.feed(Buffer.from("a"))).toEqual([]);
  }
  expect(codeOf(() => drip.feed(Buffer.from("a")))).toBe("bad_frame");
});

test("a FrameReader line is decodable by decodeFrame", () => {
  const reader = new FrameReader();
  const [line] = reader.feed(encodeFrame(ENV, KEY));
  expect(decodeFrame(line!, KEY)).toEqual(ENV);
});
