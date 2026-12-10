import { createHmac, hkdfSync } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { createServer, connect, type Socket } from "node:net";
import { afterEach, describe, expect, test } from "bun:test";
import { SendQueue, deriveKey, generateSecret, parseSecret, secretFingerprint } from "../../../src/daemon/auth.ts";
import { PeerBusError } from "../../../src/protocol/errors.ts";

/** RFC 5869 extract+expand, written independently of `crypto.hkdfSync`. */
function referenceHkdf(ikm: Buffer, salt: Buffer, info: Buffer, length: number): Buffer {
  const prk = createHmac("sha256", salt).update(ikm).digest();
  const blocks: Buffer[] = [];
  let previous = Buffer.alloc(0);
  for (let counter = 1; blocks.length * 32 < length; counter += 1) {
    previous = createHmac("sha256", prk)
      .update(Buffer.concat([previous, info, Buffer.from([counter])]))
      .digest();
    blocks.push(previous);
  }
  return Buffer.concat(blocks).subarray(0, length);
}

const FRAMES = 1000;
const FRAME_BYTES = 1024;
const CLEANUP: Array<() => void> = [];

afterEach(() => {
  for (const stop of CLEANUP.splice(0)) stop();
});

interface Pipe {
  client: Socket;
  server: Socket;
}

/** Real loopback pair. The reader pauses on a real timer because kernel backpressure cannot be faked. */
async function socketPair(pauseMs: number): Promise<Pipe> {
  const server = createServer();
  const accepted = once(server, "connection");
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  CLEANUP.push(() => server.close());
  const { port } = server.address() as { port: number };
  const client = connect(port, "127.0.0.1");
  CLEANUP.push(() => client.destroy());
  const [reader] = (await accepted) as [Socket];
  reader.on("error", () => {});
  CLEANUP.push(() => reader.destroy());
  reader.on("data", () => {
    reader.pause();
    setTimeout(() => reader.resume(), pauseMs);
  });
  return { client, server: reader };
}

/** Backpressure cannot be forced reliably on a real Bun socket, so failure paths use this event stub. */
class FakeSocket extends EventEmitter {
  readonly written: Buffer[] = [];

  constructor(private readonly accepts: boolean) {
    super();
  }

  write(buf: Buffer): boolean {
    this.written.push(buf);
    return this.accepts;
  }

  asSocket(): Socket {
    return this as unknown as Socket;
  }
}

const MIB = 1024 * 1024;

/** Yields to the event loop without binding the test to a wall-clock duration. */
function tick(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

/** A pair whose reader never reads until told to, so `write` really returns false. */
async function pausedPair(): Promise<Pipe> {
  const server = createServer();
  const accepted = once(server, "connection");
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  CLEANUP.push(() => server.close());
  const { port } = server.address() as { port: number };
  const client = connect(port, "127.0.0.1");
  client.on("error", () => {});
  CLEANUP.push(() => client.destroy());
  const [reader] = (await accepted) as [Socket];
  reader.on("error", () => {});
  CLEANUP.push(() => reader.destroy());
  reader.pause();
  return { client, server: reader };
}

describe("deriveKey", () => {
  test("matches RFC 5869 test case 1", () => {
    const ikm = Buffer.alloc(22, 0x0b);
    const salt = Buffer.from("000102030405060708090a0b0c", "hex");
    const info = Buffer.from("f0f1f2f3f4f5f6f7f8f9", "hex");
    const expected = referenceHkdf(ikm, salt, info, 42);
    // The published OKM of RFC 5869 §A.1 pins the reference helper itself.
    const published = ["3cb25f25faacd57a", "90434f64d0362f2a", "2d2d0a90cf1a5a4c", "5db02d56ecc4c5bf", "34007208d5b88718", "5865"].join("");
    expect(expected.toString("hex")).toBe(published);
    expect(Buffer.from(hkdfSync("sha256", ikm, salt, info, 42)).toString("hex")).toBe(published);
  });

  test("is symmetric, 32 bytes, and separated by pair and secret", () => {
    const secret = parseSecret(generateSecret());
    const ab = deriveKey(secret, "luxvtz", "rea", "frame-mac");
    expect(deriveKey(secret, "rea", "luxvtz", "frame-mac")).toEqual(ab);
    expect(ab).toHaveLength(32);
    expect(deriveKey(secret, "luxvtz", "vex", "frame-mac")).not.toEqual(ab);
    expect(deriveKey(Buffer.alloc(32, 1), "luxvtz", "rea", "frame-mac")).not.toEqual(ab);
  });

  test("is exactly HKDF over the peerbus/v1 info string", () => {
    const secret = parseSecret(generateSecret());
    const expected = referenceHkdf(secret, Buffer.from("peerbus/v1"), Buffer.from("frame-mac|luxvtz|rea"), 32);
    expect(deriveKey(secret, "luxvtz", "rea", "frame-mac")).toEqual(expected);
  });
});

describe("secrets", () => {
  test("generateSecret is 43 base64url chars and round-trips", () => {
    const text = generateSecret();
    expect(text).toMatch(/^[A-Za-z0-9_-]{43}$/);
    expect(parseSecret(text)).toHaveLength(32);
    expect(parseSecret(text).toString("base64url")).toBe(text);
    expect(generateSecret()).not.toBe(text);
  });

  test("parseSecret rejects anything that is not exactly 32 bytes", () => {
    const short = generateSecret().slice(0, 42);
    const long = `${generateSecret()}A`;
    // 32 bytes whose dropped trailing bits are non-zero: the decoder accepts it, the re-encode does not.
    const nonCanonical = `${"A".repeat(42)}B`;
    for (const bad of ["", "not base64url!", "AAAA", short, long, nonCanonical]) {
      expect(() => parseSecret(bad)).toThrow(PeerBusError);
      try {
        parseSecret(bad);
      } catch (error) {
        expect((error as PeerBusError).code).toBe("bad_envelope");
      }
    }
    expect(parseSecret("A".repeat(43))).toEqual(Buffer.alloc(32));
  });

  test("secretFingerprint is 8 hex chars and differs per key", () => {
    const a = parseSecret(generateSecret());
    const b = parseSecret(generateSecret());
    expect(secretFingerprint(a)).toMatch(/^[0-9a-f]{8}$/);
    expect(secretFingerprint(a)).toBe(secretFingerprint(a));
    expect(secretFingerprint(a)).not.toBe(secretFingerprint(b));
  });
});

describe("SendQueue", () => {
  test("delivers every frame in order to a slow reader", async () => {
    const { client, server } = await socketPair(2);
    const queue = new SendQueue(client);
    const received: Buffer[] = [];
    server.on("data", (chunk: Buffer) => received.push(chunk));

    const writes: Array<Promise<void>> = [];
    for (let i = 0; i < FRAMES; i += 1) {
      const frame = Buffer.alloc(FRAME_BYTES, i % 256);
      frame.writeUInt32BE(i, 0);
      writes.push(queue.write(frame));
    }
    expect(queue.pending).toBe(FRAMES);
    await Promise.all(writes);
    expect(queue.pending).toBe(0);

    const ended = once(server, "end");
    client.end();
    await ended;
    const bytes = Buffer.concat(received);
    expect(bytes).toHaveLength(FRAMES * FRAME_BYTES);
    for (let i = 0; i < FRAMES; i += 1) expect(bytes.readUInt32BE(i * FRAME_BYTES)).toBe(i);
  }, 30_000);

  test("rejects the in-flight write and every later write once the socket dies", async () => {
    const socket = new FakeSocket(false);
    const queue = new SendQueue(socket.asSocket());
    const inFlight = queue.write(Buffer.alloc(16, 1));
    await Promise.resolve();
    socket.emit("error", new Error("ECONNRESET"));

    await expect(inFlight).rejects.toThrow(PeerBusError);
    await expect(queue.write(Buffer.alloc(8))).rejects.toThrow(PeerBusError);
    expect(queue.pending).toBe(0);
  });

  test("close() fails queued writes and keeps refusing new ones", async () => {
    const socket = new FakeSocket(false);
    const queue = new SendQueue(socket.asSocket());
    const inFlight = queue.write(Buffer.alloc(16, 1));
    const queued = queue.write(Buffer.alloc(16, 2));
    await Promise.resolve();
    const settled = Promise.allSettled([inFlight, queued]);
    queue.close();
    socket.emit("close");

    expect((await settled).map((result) => result.status)).toEqual(["rejected", "rejected"]);
    await expect(queue.write(Buffer.alloc(8))).rejects.toThrow("send queue closed");
    expect(queue.pending).toBe(0);
  });

  test("waits for drain under backpressure and keeps write order", async () => {
    const socket = new FakeSocket(false);
    const queue = new SendQueue(socket.asSocket());
    const first = queue.write(Buffer.alloc(4, 1));
    const second = queue.write(Buffer.alloc(4, 2));
    await Promise.resolve();
    expect(socket.written).toHaveLength(1);

    socket.emit("drain");
    await first;
    expect(queue.pending).toBe(1);
    socket.emit("drain");
    await second;
    expect(queue.pending).toBe(0);
    expect(socket.written.map((buf) => buf[0])).toEqual([1, 2]);
  });

  test("blocks on a real socket whose reader is paused, then drains in order", async () => {
    const { client, server } = await pausedPair();
    const queue = new SendQueue(client);
    const received: Buffer[] = [];
    server.on("data", (chunk: Buffer) => received.push(chunk));

    const writes = [1, 2, 3, 4].map((n) => queue.write(Buffer.alloc(MIB, n)));
    // Let the queue run until the kernel window closes and `write` returns false.
    for (let i = 0; i < 200 && client.writableLength === 0; i += 1) await tick();
    expect(client.writableLength).toBeGreaterThan(0);
    expect(queue.pending).toBeGreaterThan(0);

    const blocked = await Promise.race([
      Promise.all(writes).then(() => "drained"),
      tick().then(() => tick()).then(() => "blocked"),
    ]);
    expect(blocked).toBe("blocked");

    server.resume();
    await Promise.all(writes);
    expect(queue.pending).toBe(0);

    const ended = once(server, "end");
    client.end();
    await ended;
    const bytes = Buffer.concat(received);
    expect(bytes).toHaveLength(4 * MIB);
    for (let i = 0; i < 4; i += 1) expect(bytes[i * MIB]).toBe(i + 1);
  }, 30_000);

  test("rejects a blocked write and every later write when a real socket dies", async () => {
    const { client } = await pausedPair();
    const queue = new SendQueue(client);
    const writes = [1, 2, 3, 4].map((n) => queue.write(Buffer.alloc(MIB, n)));
    for (let i = 0; i < 200 && client.writableLength === 0; i += 1) await tick();
    expect(queue.pending).toBeGreaterThan(0);

    const settled = Promise.allSettled(writes);
    client.destroy();
    const results = await settled;
    expect(results.some((result) => result.status === "rejected")).toBe(true);
    for (const result of results) {
      if (result.status === "rejected") {
        expect(result.reason).toBeInstanceOf(PeerBusError);
        expect((result.reason as PeerBusError).code).toBe("internal");
      }
    }
    await expect(queue.write(Buffer.alloc(8))).rejects.toThrow(PeerBusError);
    expect(queue.pending).toBe(0);
  }, 30_000);
});
