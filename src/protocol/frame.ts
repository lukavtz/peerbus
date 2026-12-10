import { createHmac, timingSafeEqual } from "node:crypto";
import { MAX_ENVELOPE_BYTES, MAX_FRAME_BYTES } from "./limits.ts";
import { PeerBusError } from "./errors.ts";
import { PEER_ID, parseJson, validateEnvelope, type Envelope } from "./envelope.ts";

const VERSION = "PB/1";
const NEWLINE = 0x0a;
const MAX_LINE_BYTES = MAX_FRAME_BYTES - 1; // the frame limit counts the newline
const BASE64URL = /^[A-Za-z0-9_-]+$/;

/** `PB/1 <from> <to> <mac> <body>\n`; the MAC covers the ASCII bytes of `<from> <to> <body>`. */
export function encodeFrame(env: Envelope, key: Buffer): Buffer {
  const checked = validateEnvelope(env, { from: env.from, to: env.to });
  const json = Buffer.from(JSON.stringify(checked), "utf8");
  if (json.byteLength > MAX_ENVELOPE_BYTES) throw new PeerBusError("bad_envelope", "envelope too large");
  const body = json.toString("base64url");
  const mac = createHmac("sha256", key)
    .update(`${checked.from} ${checked.to} ${body}`, "ascii")
    .digest("base64url");
  return Buffer.from(`${VERSION} ${checked.from} ${checked.to} ${mac} ${body}\n`, "ascii");
}

/** Non-canonical base64url (stray trailing bits) would let one payload travel under two fields. */
function decodeBase64Url(field: string): Buffer {
  const bytes = Buffer.from(field, "base64url");
  if (!BASE64URL.test(field) || bytes.toString("base64url") !== field) {
    throw new PeerBusError("bad_frame", "malformed frame");
  }
  return bytes;
}

export function decodeFrame(line: Buffer, key: Buffer): Envelope {
  if (line.byteLength > MAX_FRAME_BYTES) throw new PeerBusError("bad_frame", "frame too large");
  const raw = line[line.byteLength - 1] === NEWLINE ? line.subarray(0, -1) : line;
  const fields = raw.toString("utf8").split(" ");
  if (fields.length !== 5) throw new PeerBusError("bad_frame", "malformed frame");
  const [version, from, to, macField, bodyField] = fields as [string, string, string, string, string];
  if (version !== VERSION || !PEER_ID.test(from) || !PEER_ID.test(to) || !BASE64URL.test(bodyField)) {
    throw new PeerBusError("bad_frame", "malformed frame");
  }
  const expected = createHmac("sha256", key).update(`${from} ${to} ${bodyField}`, "ascii").digest();
  const mac = decodeBase64Url(macField);
  // timingSafeEqual throws on a length mismatch, so the length is compared first.
  if (mac.byteLength !== expected.byteLength) throw new PeerBusError("bad_mac", "mac length");
  if (!timingSafeEqual(mac, expected)) throw new PeerBusError("bad_mac", "mac mismatch");
  const body = decodeBase64Url(bodyField);
  if (body.byteLength > MAX_ENVELOPE_BYTES) throw new PeerBusError("bad_envelope", "envelope too large");
  return validateEnvelope(parseJson(body.toString("utf8")), { from, to });
}

export class FrameReader {
  #chunks: Buffer[] = [];
  #pending = 0;

  /** Complete lines without the newline; throws as soon as a line can no longer fit the frame limit. */
  feed(chunk: Buffer): Buffer[] {
    const lines: Buffer[] = [];
    let start = 0;
    for (let nl = chunk.indexOf(NEWLINE); nl !== -1; nl = chunk.indexOf(NEWLINE, start)) {
      const tail = Buffer.from(chunk.subarray(start, nl));
      const line = this.#chunks.length > 0 ? Buffer.concat([...this.#chunks, tail]) : tail;
      if (line.byteLength > MAX_LINE_BYTES) throw new PeerBusError("bad_frame", "frame too large");
      lines.push(line);
      this.#chunks = [];
      this.#pending = 0;
      start = nl + 1;
    }
    if (start < chunk.byteLength) {
      const tail = Buffer.from(chunk.subarray(start));
      if (this.#pending + tail.byteLength > MAX_LINE_BYTES) {
        throw new PeerBusError("bad_frame", "frame too large");
      }
      this.#chunks.push(tail);
      this.#pending += tail.byteLength;
    }
    return lines;
  }

  reset(): void {
    this.#chunks = [];
    this.#pending = 0;
  }

  get buffered(): number {
    return this.#pending;
  }
}
