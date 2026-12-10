import { describe, expect, test } from "bun:test";
import { deriveKey } from "../../src/daemon/auth.ts";
import type { Envelope } from "../../src/protocol/envelope.ts";
import { decodeFrame, encodeFrame } from "../../src/protocol/frame.ts";

const KEY = deriveKey(Buffer.alloc(32, 7), "luxvtz", "rea", "frame-mac");
const FRAMES = 20_000;
const WARMUP = 2_000;
/** The plan's floor: verify + parse at least 5 000 one-KiB frames per second. */
const MIN_DECODE_PER_S = 5_000;
const MIN_ENCODE_PER_S = 5_000;

/** A `say` whose frame is about one KiB: 900 bytes of text plus the envelope's own fields. */
function envelope(index: number): Envelope {
  return {
    id: `bench-${index}-0000-4000-8000-000000000000`,
    kind: "say",
    from: "rea",
    to: "luxvtz",
    agent: "main",
    hop: 0,
    text: `${index}`.padEnd(600, "x"),
  };
}

describe("frame benchmark", () => {
  test("decodeFrame verifies and parses at least 5 000 one-KiB frames per second", () => {
    const line = encodeFrame(envelope(0), KEY);
    expect(line.byteLength).toBeGreaterThanOrEqual(1_000);
    expect(line.byteLength).toBeLessThan(1_100);

    for (let i = 0; i < WARMUP; i += 1) decodeFrame(line, KEY);
    const started = performance.now();
    for (let i = 0; i < FRAMES; i += 1) decodeFrame(line, KEY);
    const elapsedMs = performance.now() - started;
    const perSecond = (FRAMES * 1_000) / elapsedMs;

    console.log(
      `frame: decode ${perSecond.toFixed(0)} frames/s (${(elapsedMs / FRAMES * 1_000).toFixed(1)} µs/frame, ${line.byteLength} B) — threshold ${MIN_DECODE_PER_S} frames/s`,
    );
    expect(perSecond).toBeGreaterThanOrEqual(MIN_DECODE_PER_S);
  });

  test("encodeFrame signs at least 5 000 one-KiB frames per second", () => {
    const envelopes = Array.from({ length: FRAMES }, (_, index) => envelope(index));
    for (let i = 0; i < WARMUP; i += 1) encodeFrame(envelopes[i]!, KEY);
    const started = performance.now();
    for (const env of envelopes) encodeFrame(env, KEY);
    const elapsedMs = performance.now() - started;
    const perSecond = (FRAMES * 1_000) / elapsedMs;

    console.log(
      `frame: encode ${perSecond.toFixed(0)} frames/s (${(elapsedMs / FRAMES * 1_000).toFixed(1)} µs/frame) — threshold ${MIN_ENCODE_PER_S} frames/s`,
    );
    expect(perSecond).toBeGreaterThanOrEqual(MIN_ENCODE_PER_S);
  });
});
