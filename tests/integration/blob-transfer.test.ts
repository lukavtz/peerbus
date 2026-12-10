import { afterEach, describe, expect, test } from "bun:test";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { connect, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Envelope } from "../../src/protocol/envelope.ts";
import { decodeFrame, encodeFrame } from "../../src/protocol/frame.ts";
import { MAX_BLOB_BYTES, MAX_CONCURRENT_BLOBS } from "../../src/protocol/limits.ts";
import { deadline, startCluster, until, type Cluster } from "./helpers/nodes.ts";

const NEWLINE = 0x0a;
const EIGHT_MIB = 8 * 1024 * 1024;
/** The largest legal blob: far more than socket buffers can hold, so a reader that stops reading blocks the sender. */
const HUGE = 64 * 1024 * 1024;
/** A blob that fits one TCP segment, so the stream B refuses is the stream A sent, byte for byte. */
const SMALL = 4096;
const HEAVY_TIMEOUT_MS = 15_000;
const HUGE_TIMEOUT_MS = 60_000;

type Blob = NonNullable<Envelope["blob"]>;

let cluster: Cluster | undefined;
const staged: string[] = [];
const readers: SlowReader[] = [];

afterEach(async () => {
  for (const reader of readers.splice(0)) reader.close();
  await cluster?.cleanup();
  cluster = undefined;
  for (const dir of staged.splice(0)) await rm(dir, { recursive: true, force: true }).catch(() => {});
});

const sha256 = (bytes: Buffer): string => createHash("sha256").update(bytes).digest("hex");

/** A file outside the node roots, so nothing but the transfer moves it. */
async function stageFile(size: number): Promise<{ path: string; digest: string; size: number }> {
  const dir = await mkdtemp(join(tmpdir(), "peerbus-stage-"));
  staged.push(dir);
  const bytes = randomBytes(size);
  const path = join(dir, "payload.bin");
  await writeFile(path, bytes);
  return { path, digest: sha256(bytes), size };
}

/** Sends a say carrying `blob` and returns the envelope id the recipient spooled, with that same blob. */
async function sendBlob(cluster: Cluster, to: string, blob: Blob, id = randomUUID()): Promise<{ id: string; blob: Blob }> {
  const a = cluster.node("a");
  expect(await a.send(to, { id, text: "here is the file", blob })).toEqual({ outcome: "delivered" });
  const [item] = (await cluster.drain(cluster.node(to))).items;
  if (item === undefined || item.id !== id) throw new Error("the envelope never reached the spool");
  return { id, blob };
}

/** Publishes the same bytes in a node's store, so that node does not start a fetch of its own. */
async function publish(cluster: Cluster, nodeId: string, file: { path: string; digest: string; size: number }): Promise<void> {
  const node = cluster.node(nodeId);
  expect(await node.blobs.putFile(file.path)).toEqual({ sha256: file.digest, size: file.size });
}

/**
 * A peer link that takes bytes from its socket only when told to. While it holds, the socket
 * buffers fill and the peer's writes block, so its transfer slot stays reserved for as long as
 * the test needs. The blob is hashed as it arrives, so a large transfer costs no memory here.
 */
class SlowReader {
  readonly #socket: Socket;
  readonly #key: Buffer;
  readonly #hash = createHash("sha256");
  readonly #announced = Promise.withResolvers<number>();
  readonly #finished = Promise.withResolvers<string>();
  /** Stop reading the moment `blob.ok` has been parsed. */
  readonly #holdOnAnnounce: boolean;
  #line = Buffer.alloc(0);
  #remaining = 0;
  #holding = false;

  private constructor(socket: Socket, key: Buffer, holdOnAnnounce: boolean) {
    this.#socket = socket;
    this.#key = key;
    this.#holdOnAnnounce = holdOnAnnounce;
    // A refusal may arrive before a test asks for either promise; it must not surface as an unhandled rejection.
    this.#announced.promise.catch(() => {});
    this.#finished.promise.catch(() => {});
    socket.on("readable", () => this.#pump());
  }

  static async connect(port: number, key: Buffer, holdOnAnnounce: boolean): Promise<SlowReader> {
    const socket = connect({ host: "127.0.0.1", port });
    socket.on("error", () => {});
    const connected = Promise.withResolvers<void>();
    socket.once("connect", connected.resolve);
    socket.once("error", connected.reject);
    await deadline(connected.promise, "a slow reader to connect");
    return new SlowReader(socket, key, holdOnAnnounce);
  }

  /** Blob bytes still owed on the wire; 0 once the stream is complete. */
  get remaining(): number {
    return this.#remaining;
  }

  /** The announced blob size, once `blob.ok` has been read. */
  get announced(): Promise<number> {
    return deadline(this.#announced.promise, "a blob.ok frame", 5_000);
  }

  /** The digest of the bytes that followed `blob.ok`, once `blob.done` has been read. */
  get finished(): Promise<string> {
    return deadline(this.#finished.promise, "a blob.done frame", 10_000);
  }

  request(env: Envelope): void {
    this.#socket.write(encodeFrame(env, this.#key));
  }

  /** Takes everything that is waiting and keeps taking until the stream is complete. */
  release(): void {
    this.#holding = false;
    this.#pump();
  }

  close(): void {
    this.#socket.destroy();
  }

  #pump(): void {
    while (!this.#holding) {
      const chunk = this.#socket.read() as Buffer | null;
      if (chunk === null) return;
      this.#consume(chunk);
    }
  }

  #fail(error: Error): void {
    this.#announced.reject(error);
    this.#finished.reject(error);
  }

  #consume(chunk: Buffer): void {
    let pos = 0;
    try {
      while (pos < chunk.byteLength) {
        if (this.#remaining > 0) {
          const take = Math.min(this.#remaining, chunk.byteLength - pos);
          this.#hash.update(chunk.subarray(pos, pos + take));
          this.#remaining -= take;
          pos += take;
          continue;
        }
        const newline = chunk.indexOf(NEWLINE, pos);
        if (newline === -1) {
          this.#line = Buffer.concat([this.#line, chunk.subarray(pos)]);
          return;
        }
        this.#line = Buffer.concat([this.#line, chunk.subarray(pos, newline + 1)]);
        pos = newline + 1;
        this.#frame(decodeFrame(this.#line, this.#key));
        this.#line = Buffer.alloc(0);
      }
    } catch (error) {
      this.#fail(error instanceof Error ? error : new Error(String(error)));
    }
  }

  #frame(env: Envelope): void {
    if (env.kind === "blob.ok") {
      const size = env.blob?.size;
      if (size === undefined) {
        this.#fail(new Error("blob.ok carried no blob"));
        return;
      }
      this.#remaining = size;
      this.#holding = this.#holdOnAnnounce;
      this.#announced.resolve(size);
    } else if (env.kind === "blob.done") {
      this.#finished.resolve(this.#hash.digest("hex"));
    } else if (env.kind === "blob.err") {
      this.#fail(new Error(`the transfer was refused: ${env.error?.code ?? "unknown"}`));
    }
  }
}

/** A reader that stops reading right after the announcement, so the sender's slot stays reserved. */
async function holdingReader(cluster: Cluster, nodeId: string, peerId: string): Promise<SlowReader> {
  const reader = await SlowReader.connect(cluster.port(nodeId), cluster.node(nodeId).key(peerId), true);
  readers.push(reader);
  return reader;
}

/** A reader that takes the whole stream. */
async function drainingReader(cluster: Cluster, nodeId: string, peerId: string): Promise<SlowReader> {
  const reader = await SlowReader.connect(cluster.port(nodeId), cluster.node(nodeId).key(peerId), false);
  readers.push(reader);
  return reader;
}

describe("blob transfer between two daemons", () => {
  test("an 8 MiB blob is pulled by B and published under the digest A computed", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const file = await stageFile(EIGHT_MIB);
    const put = await a.blobs.putFile(file.path);
    expect(put).toEqual({ sha256: file.digest, size: EIGHT_MIB });

    await sendBlob(cluster, "b", { ...put, name: "payload.bin" });

    // The fetch runs after the ack; the published file is the completion signal, so wait on it.
    await until(() => b.blobs.has(file.digest), 5_000, "B to publish the blob");
    const published = b.blobs.pathFor(file.digest);
    const received = await readFile(published);
    expect(sha256(received)).toBe(file.digest);
    expect(received.byteLength).toBe(EIGHT_MIB);
    expect(await a.blobs.has(file.digest)).toBe(true);

    // A session is handed the local path, never the bytes.
    const session = await b.ipcClient();
    const answer = await session.request({ t: "pull", id: "p1", limit: 10 });
    if (answer.t !== "inbox.items") throw new Error(`pull was answered with ${answer.t}`);
    expect(answer.scanned).toBe(1);
    expect(answer.items[0]?.blobPath).toBe(published);
    expect(answer.items[0]?.envelope.blob).toEqual({ sha256: file.digest, size: EIGHT_MIB, name: "payload.bin" });
  }, HEAVY_TIMEOUT_MS);

  test("a blob stream with one flipped byte is rejected as corrupt and leaves nothing behind", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const file = await stageFile(SMALL);
    const put = await a.blobs.putFile(file.path);
    expect(put).toEqual({ sha256: file.digest, size: SMALL });

    // A serves what is in its store; one byte is flipped after staging, so the stream B receives has
    // the announced length and the wrong digest.
    const corrupt = Buffer.from(await readFile(file.path));
    corrupt[SMALL >> 1] = (corrupt[SMALL >> 1]! ^ 0xff) & 0xff;
    await writeFile(a.blobs.pathFor(file.digest), corrupt);

    // Count what B's store was handed, so a truncated stream cannot pass for a corrupted one.
    const seen: number[] = [];
    const receive = b.blobs.receive.bind(b.blobs);
    b.blobs.receive = async (digest, size, source, peer) => {
      const counted = (async function* () {
        let total = 0;
        for await (const chunk of source) {
          total += chunk.length;
          yield chunk;
        }
        seen.push(total);
      })();
      return receive(digest, size, counted, peer);
    };

    const envelope = await sendBlob(cluster, "b", { ...put, name: "payload.bin" });

    await until(() => b.logs.some((line) => line.includes("blob fetch failed: blob_corrupt")), 5_000, "B to refuse the corrupt stream");
    expect(seen).toEqual([SMALL]);
    expect(await b.blobs.has(file.digest)).toBe(false);
    await expect(readFile(b.blobs.pathFor(file.digest))).rejects.toThrow();
    expect(await readdir(join(b.root, "blobs", "tmp"))).toEqual([]);
    // The envelope itself was accepted before the bytes arrived; only the blob is refused.
    expect((await cluster.drain(b)).items.map((item) => item.id)).toEqual([envelope.id]);
  });

  test("a third node that is not part of the envelope cannot fetch its blob from B", async () => {
    cluster = await startCluster({ ids: ["a", "b", "c"] });
    const a = cluster.node("a");
    const b = cluster.node("b");
    const c = cluster.node("c");
    const file = await stageFile(SMALL);
    const put = await a.blobs.putFile(file.path);
    // B holds the bytes already, so the only transfers here are the ones asked for explicitly.
    await publish(cluster, "b", file);
    const envelope = await sendBlob(cluster, "b", { ...put, name: "payload.bin" });
    expect(await b.blobs.has(file.digest)).toBe(true);

    // C asks B: a valid MAC, a real digest, an envelope it was never part of.
    const link = await cluster.raw("b", "c");
    link.send({ id: randomUUID(), kind: "blob.get", from: "c", to: "b", hop: 0, replyTo: envelope.id, blob: envelope.blob });
    const refusal = await link.until("blob.err");
    expect(refusal).toMatchObject({ kind: "blob.err", replyTo: envelope.id, error: { code: "blob_unauthorized" } });
    expect(link.blobs).toEqual([]);
    expect(await c.blobs.has(file.digest)).toBe(false);

    // The sender of that envelope may fetch it from B.
    const allowed = await cluster.raw("b", "a");
    allowed.send({ id: randomUUID(), kind: "blob.get", from: "a", to: "b", hop: 0, replyTo: envelope.id, blob: envelope.blob });
    expect(await allowed.until("blob.ok")).toMatchObject({ blob: { sha256: file.digest, size: SMALL, name: "payload.bin" } });
    await allowed.until("blob.done");
    expect(allowed.blobs).toHaveLength(1);
    expect(sha256(allowed.blobs[0]!)).toBe(file.digest);
  });

  test("the right envelope with a different digest is refused by both nodes", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const file = await stageFile(2048);
    const other = await stageFile(1024);
    const put = await a.blobs.putFile(file.path);
    const otherPut = await a.blobs.putFile(other.path);
    expect(otherPut.sha256).not.toBe(put.sha256);
    // Both nodes hold the other blob too, so the only thing wrong with the request is the envelope it names.
    await publish(cluster, "a", other);
    await publish(cluster, "b", file);
    await publish(cluster, "b", other);
    const envelope = await sendBlob(cluster, "b", { ...put, name: "payload.bin" });
    const request = (from: string, to: string): Envelope => ({
      id: randomUUID(),
      kind: "blob.get",
      from,
      to,
      hop: 0,
      replyTo: envelope.id,
      blob: { sha256: otherPut.sha256, size: otherPut.size, name: "other.bin" },
    });

    // B knows the envelope from its spool, A from the envelopes it sent.
    const fromB = await cluster.raw("a", "b");
    fromB.send(request("b", "a"));
    expect(await fromB.until("blob.err")).toMatchObject({ replyTo: envelope.id, error: { code: "blob_unauthorized" } });
    expect(fromB.blobs).toEqual([]);

    const fromA = await cluster.raw("b", "a");
    fromA.send(request("a", "b"));
    expect(await fromA.until("blob.err")).toMatchObject({ replyTo: envelope.id, error: { code: "blob_unauthorized" } });
    expect(fromA.blobs).toEqual([]);
  });

  test("a third concurrent fetch is refused while two transfers hold the slots", async () => {
    cluster = await startCluster({ ids: ["a", "b", "c", "d"] });
    const a = cluster.node("a");
    expect(MAX_CONCURRENT_BLOBS).toBe(2);
    expect(HUGE).toBe(MAX_BLOB_BYTES);
    const first = await stageFile(HUGE);
    const second = await stageFile(HUGE);
    const firstPut = await a.blobs.putFile(first.path);
    const secondPut = await a.blobs.putFile(second.path);
    // B and C hold their blobs already, so their daemons do not start fetches that would take the slots.
    await publish(cluster, "b", first);
    await publish(cluster, "c", second);
    const one = await sendBlob(cluster, "b", { ...firstPut, name: "first.bin" });
    const two = await sendBlob(cluster, "c", { ...secondPut, name: "second.bin" });

    // Each reader stops taking bytes the moment it has seen the announcement. A blob this large
    // cannot fit into socket buffers, so A's writes block and both slots stay reserved.
    const slowB = await holdingReader(cluster, "a", "b");
    slowB.request({ id: randomUUID(), kind: "blob.get", from: "b", to: "a", hop: 0, replyTo: one.id, blob: one.blob });
    expect(await slowB.announced).toBe(HUGE);
    const slowC = await holdingReader(cluster, "a", "c");
    slowC.request({ id: randomUUID(), kind: "blob.get", from: "c", to: "a", hop: 0, replyTo: two.id, blob: two.blob });
    expect(await slowC.announced).toBe(HUGE);
    expect(slowB.remaining).toBeGreaterThan(0);
    expect(slowC.remaining).toBeGreaterThan(0);

    // Both slots are taken, so a third peer is told to wait rather than served.
    const third = await cluster.raw("a", "d");
    third.send({ id: randomUUID(), kind: "blob.get", from: "d", to: "a", hop: 0, replyTo: one.id, blob: one.blob });
    const refusal = await third.until("blob.err");
    expect(refusal).toMatchObject({ kind: "blob.err", replyTo: one.id, error: { code: "rate_limited" } });
    expect(third.blobs).toEqual([]);
    expect(a.logs.some((line) => line.includes("d: blob.get refused: rate_limited"))).toBe(true);

    // Draining the readers lets both transfers finish with the right bytes.
    slowB.release();
    slowC.release();
    expect(await slowB.finished).toBe(first.digest);
    expect(await slowC.finished).toBe(second.digest);
    expect(slowB.remaining).toBe(0);
    expect(slowC.remaining).toBe(0);

    // With the slots free, the same request from D is refused for the other reason: it is not part of the envelope.
    const outsider = await cluster.raw("a", "d");
    outsider.send({ id: randomUUID(), kind: "blob.get", from: "d", to: "a", hop: 0, replyTo: one.id, blob: one.blob });
    expect(await outsider.until("blob.err")).toMatchObject({ error: { code: "blob_unauthorized" } });

    // And a peer of the envelope is served again.
    const retry = await drainingReader(cluster, "a", "b");
    retry.request({ id: randomUUID(), kind: "blob.get", from: "b", to: "a", hop: 0, replyTo: one.id, blob: one.blob });
    expect(await retry.announced).toBe(HUGE);
    expect(await retry.finished).toBe(first.digest);
  }, HUGE_TIMEOUT_MS);
});
