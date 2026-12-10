import { afterEach, describe, expect, test } from "bun:test";
import { createHash, createHmac, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { connect, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { deriveKey } from "../../../src/daemon/auth.ts";
import { BlobStore } from "../../../src/daemon/blobs.ts";
import { parseConfig, type Config } from "../../../src/daemon/config.ts";
import { Dedup } from "../../../src/daemon/dedup.ts";
import { createOutbound, type Outbound } from "../../../src/daemon/outbound.ts";
import { startServer, type RunningServer, type ServerOptions } from "../../../src/daemon/server.ts";
import { Spool } from "../../../src/daemon/spool.ts";
import type { Envelope } from "../../../src/protocol/envelope.ts";
import { PeerBusError } from "../../../src/protocol/errors.ts";
import { decodeFrame, encodeFrame, FrameReader } from "../../../src/protocol/frame.ts";
import { MAX_ACCEPTS_PER_MIN, MAX_CONNS_PER_PEER } from "../../../src/protocol/limits.ts";

const SECRET = Buffer.alloc(32, 7);

interface Node {
  readonly id: string;
  readonly config: Config;
  readonly server: RunningServer;
  readonly spool: Spool;
  readonly blobs: BlobStore;
  readonly secrets: Map<string, Buffer>;
  readonly logs: string[];
  readonly stored: Envelope[];
  readonly root: string;
}

const nodes: Node[] = [];
const sockets: Socket[] = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.destroy();
  for (const node of nodes.splice(0).reverse()) {
    await node.server.close();
    await rm(node.root, { recursive: true, force: true });
  }
});

/** Polls until `probe` returns a value; a probe that throws or returns undefined is "not yet". */
async function waitForValue<T>(probe: () => Promise<T | undefined>, what: string): Promise<T> {
  const deadline = Date.now() + 3_000;
  for (;;) {
    const value = await probe().catch(() => undefined);
    if (value !== undefined) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(1);
  }
}

async function waitFor(predicate: () => boolean | Promise<boolean>, what: string): Promise<void> {
  const deadline = Date.now() + 3_000;
  while (!(await predicate())) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(1);
  }
}

function keyFor(a: string, b: string): Buffer {
  return deriveKey(SECRET, a, b, "frame-mac");
}

/** Test ids keep the UUID shape `Envelope.id` has, so a readable prefix survives the type. */
function id(name: string): Envelope["id"] {
  return `${name}-0000-4000-8000-000000000000`;
}

function say(from: string, to: string, envelopeId: string = randomUUID(), extra: Partial<Envelope> = {}): Envelope {
  return { id: envelopeId, kind: "say", from, to, agent: "main", text: `hi ${envelopeId}`, hop: 0, ...extra };
}

/** Builds a daemon node; `peer` is the one peer it knows and its port is patched in by `start`. */
async function node(
  selfId: string,
  peerId: string,
  listen: { mode: "tailnet" | "loopback" },
  over: Partial<ServerOptions> = {},
): Promise<Node> {
  const root = await mkdtemp(join(tmpdir(), `peerbus-server-${selfId}-`));
  const dedup = new Dedup(root);
  await dedup.load(0);
  const spool = new Spool(root, dedup);
  const blobs = new BlobStore(root);
  const logs: string[] = [];
  const stored: Envelope[] = [];
  const secrets = new Map([[peerId, SECRET]]);
  const config = parseConfig(
    JSON.stringify({
      self: { id: selfId, listen: { mode: listen.mode, port: 1 } },
      peers: { [peerId]: { host: "127.0.0.1", port: 1, node: `${peerId}.example`, ask: "allow" } },
      daemon: { script: null },
    }),
  );
  // `parseConfig` rejects port 0, so the ephemeral port is set on the parsed object instead.
  config.self.listen.port = 0;
  const server = await startServer({
    config,
    secrets,
    spool,
    blobs,
    nowMs: () => 1_000,
    log: (_level, message) => void logs.push(message),
    onAsk: async (env, reply) => {
      await reply({ id: randomUUID(), kind: "ask.deny", from: selfId, to: env.from, hop: 0, replyTo: env.id, error: { code: "no_session", message: "no_session" } });
    },
    onStored: (env) => void stored.push(env),
    ...over,
  });
  const created: Node = { id: selfId, config, server, spool, blobs, secrets, logs, stored, root };
  nodes.push(created);
  return created;
}

/**
 * A raw client that speaks the wire format: frame lines, and the raw byte stream that follows a
 * `blob.ok` frame. It is deliberately independent of `PeerLink`, so the server is tested, not itself.
 */
class Client {
  readonly frames: Envelope[] = [];
  readonly blobs: Buffer[] = [];
  readonly failures: string[] = [];
  closed = false;
  readonly #socket: Socket;
  readonly #key: Buffer;
  #buffer = Buffer.alloc(0);

  private constructor(socket: Socket, key: Buffer) {
    this.#socket = socket;
    this.#key = key;
    socket.on("error", () => {});
    socket.on("close", () => (this.closed = true));
    socket.on("data", (chunk) => this.#feed(Buffer.from(chunk)));
  }

  static async connect(selfId: string, peerId: string, port: number, host = "127.0.0.1"): Promise<Client> {
    const socket = connect({ host, port });
    sockets.push(socket);
    await once(socket, "connect");
    return new Client(socket, keyFor(selfId, peerId));
  }

  #feed(chunk: Buffer): void {
    this.#buffer = Buffer.concat([this.#buffer, chunk]);
    for (;;) {
      const newline = this.#buffer.indexOf(0x0a);
      if (newline === -1) return;
      let env: Envelope;
      try {
        env = decodeFrame(this.#buffer.subarray(0, newline + 1), this.#key);
      } catch (error) {
        this.failures.push(String(error));
        this.#buffer = this.#buffer.subarray(newline + 1);
        continue;
      }
      let end = newline + 1;
      const size = env.kind === "blob.ok" ? env.blob?.size : undefined;
      if (size !== undefined) {
        if (this.#buffer.byteLength < end + size) return;
        this.blobs.push(Buffer.from(this.#buffer.subarray(end, end + size)));
        end += size;
      }
      this.frames.push(env);
      this.#buffer = this.#buffer.subarray(end);
    }
  }

  send(env: Envelope, key: Buffer = this.#key): void {
    this.#socket.write(encodeFrame(env, key));
  }

  write(bytes: Buffer): void {
    this.#socket.write(bytes);
  }

  async until(kind: Envelope["kind"]): Promise<Envelope> {
    await waitFor(() => this.frames.some((env) => env.kind === kind), `a ${kind} frame`);
    return this.frames.find((env) => env.kind === kind)!;
  }

  async closedNow(): Promise<void> {
    await waitFor(() => this.closed, "the connection to close");
  }

  destroy(): void {
    this.#socket.destroy();
  }
}

describe("server frame exchange", () => {
  test("say from a raw client is spooled and acked", async () => {
    const a = await node("luxvtz", "rea", { mode: "loopback" });
    const client = await Client.connect("luxvtz", "rea", a.server.port);
    const env = say("rea", "luxvtz", id("m1"));
    client.send(env);
    const ack = await client.until("ack");
    expect(ack).toMatchObject({ kind: "ack", from: "luxvtz", to: "rea", replyTo: id("m1") });
    expect(ack.dup).toBeUndefined();
    expect(await a.spool.find(id("m1"))).toEqual(env);
    expect(a.stored).toEqual([env]);
    expect(a.server.connections()).toBe(1);
  });

  test("two servers: say is delivered and acked through the outbound queue", async () => {
    const a = await node("luxvtz", "rea", { mode: "loopback" });
    const b = await node("rea", "luxvtz", { mode: "loopback" });
    const outbound = createOutbound({
      config: { ...a.config, peers: { rea: { host: "127.0.0.1", port: b.server.port, node: "rea.example", ask: "allow" } } },
      secrets: a.secrets,
      blobs: a.blobs,
      nowMs: () => 1_000,
      log: () => {},
      sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
    });
    try {
      expect(await outbound.send("rea", say("luxvtz", "rea", id("m2")), 5_000)).toEqual({ outcome: "delivered" });
      expect(await b.spool.find(id("m2"))).toMatchObject({ id: id("m2"), from: "luxvtz", to: "rea" });
      expect(b.stored.map((env) => env.id)).toEqual([id("m2")]);
      expect(b.server.connections()).toBe(1);
      expect(a.server.connections()).toBe(0);
    } finally {
      await outbound.close();
    }
  });

  test("the same frame twice gets dup on the second ack and one spool entry", async () => {
    const a = await node("luxvtz", "rea", { mode: "loopback" });
    const client = await Client.connect("luxvtz", "rea", a.server.port);
    client.send(say("rea", "luxvtz", id("m3")));
    await client.until("ack");
    client.send(say("rea", "luxvtz", id("m3")));
    await waitFor(() => client.frames.filter((env) => env.kind === "ack").length === 2, "the second ack");
    expect(client.frames[1]).toMatchObject({ kind: "ack", replyTo: id("m3"), dup: true });
    const { items, scanned } = await a.spool.undelivered(10);
    expect(items.map((env) => env.id)).toEqual([id("m3")]);
    expect(scanned).toBe(1);
    expect(a.stored).toHaveLength(1);
  });

  test("a from that is not a configured peer closes the connection with unknown_peer", async () => {
    const a = await node("luxvtz", "rea", { mode: "loopback" });
    const client = await Client.connect("luxvtz", "mallory", a.server.port);
    client.send(say("mallory", "luxvtz", id("m4")), keyFor("luxvtz", "mallory"));
    await client.closedNow();
    expect(client.frames).toEqual([]);
    expect(a.stored).toEqual([]);
    expect(a.logs).toContain("unidentified: unknown_peer");
    expect(a.server.connections()).toBe(0);
  });

  test("a configured peer without a secret cannot authenticate", async () => {
    const a = await node("luxvtz", "rea", { mode: "loopback" }, { secrets: new Map() });
    const client = await Client.connect("luxvtz", "rea", a.server.port);
    client.send(say("rea", "luxvtz", id("m5")));
    await client.closedNow();
    expect(client.frames).toEqual([]);
    expect(a.logs).toContain("unidentified: unknown_peer");
  });

  test("hop 1 is refused as unsupported", async () => {
    const a = await node("luxvtz", "rea", { mode: "loopback" });
    const client = await Client.connect("luxvtz", "rea", a.server.port);
    const env = say("rea", "luxvtz", id("m6"));
    client.send(env);
    await client.until("ack");
    // A forged hop needs a MAC, so the sender's own key is reused on a hand-built body.
    const body = Buffer.from(JSON.stringify({ ...env, id: id("m7"), hop: 1 }), "utf8").toString("base64url");
    const mac = macFor(body, "rea", "luxvtz");
    client.write(Buffer.from(`PB/1 rea luxvtz ${mac} ${body}\n`, "ascii"));
    await client.closedNow();
    expect(a.stored.map((stored) => stored.id)).toEqual([id("m6")]);
  });
});

function macFor(body: string, from: string, to: string): string {
  return createHmac("sha256", keyFor(from, to)).update(`${from} ${to} ${body}`, "ascii").digest("base64url");
}

describe("server admission", () => {
  test("more than MAX_CONNS_PER_PEER links of one peer get rate_limited and are dropped", async () => {
    const a = await node("luxvtz", "rea", { mode: "loopback" });
    const clients: Client[] = [];
    for (let i = 0; i < MAX_CONNS_PER_PEER; i++) {
      const client = await Client.connect("luxvtz", "rea", a.server.port);
      clients.push(client);
      client.send(say("rea", "luxvtz", id(`c${i}`)));
      await client.until("ack");
    }
    expect(a.server.connections()).toBe(MAX_CONNS_PER_PEER);
    const extra = await Client.connect("luxvtz", "rea", a.server.port);
    extra.send(say("rea", "luxvtz", id("extra")));
    const error = await extra.until("error");
    expect(error).toMatchObject({ kind: "error", replyTo: id("extra"), error: { code: "rate_limited" } });
    await extra.closedNow();
    expect(a.server.connections()).toBe(MAX_CONNS_PER_PEER);
    expect(await a.spool.find(id("extra"))).toBeUndefined();

    clients[0]!.destroy();
    await waitFor(() => a.server.connections() === MAX_CONNS_PER_PEER - 1, "the first link to close");
    const again = await Client.connect("luxvtz", "rea", a.server.port);
    again.send(say("rea", "luxvtz", id("after")));
    expect(await again.until("ack")).toMatchObject({ replyTo: id("after") });
    expect(a.server.connections()).toBe(MAX_CONNS_PER_PEER);
  });

  test("more than MAX_ACCEPTS_PER_MIN connections from one address are destroyed", async () => {
    const a = await node("luxvtz", "rea", { mode: "loopback" });
    for (let i = 0; i < MAX_ACCEPTS_PER_MIN; i++) {
      const client = await Client.connect("luxvtz", "rea", a.server.port);
      client.send(say("rea", "luxvtz", id(`a${i}`)));
      await client.until("ack");
      client.destroy();
    }
    await waitFor(() => a.server.connections() === 0, "every link to close");
    const refused = await Client.connect("luxvtz", "rea", a.server.port);
    refused.send(say("rea", "luxvtz", id("refused")));
    await refused.closedNow();
    expect(refused.frames).toEqual([]);
    expect(a.logs).toContain("127.0.0.1: rate_limited");
    expect(a.stored).toHaveLength(MAX_ACCEPTS_PER_MIN);
  });
});

describe("server blobs", () => {
  const bytes = Buffer.concat([Buffer.from("PB/1 rea luxvtz fake mac body\n"), Buffer.from("payload bytes")]);

  async function withBlob(): Promise<{ a: Node; blob: NonNullable<Envelope["blob"]> }> {
    const a = await node("luxvtz", "rea", { mode: "loopback" });
    const file = join(a.root, "note.bin");
    await writeFile(file, bytes);
    return { a, blob: { ...(await a.blobs.putFile(file)), name: "note.bin" } };
  }

  test("an authorized blob.get streams blob.ok, exactly the bytes and blob.done", async () => {
    const { a, blob } = await withBlob();
    await a.spool.append(say("luxvtz", "rea", id("e1"), { blob }), 1_000);
    const client = await Client.connect("luxvtz", "rea", a.server.port);
    client.send(say("rea", "luxvtz", id("hello")));
    await client.until("ack");
    client.send({ id: id("g1"), kind: "blob.get", from: "rea", to: "luxvtz", hop: 0, replyTo: id("e1"), blob });
    await client.until("blob.done");
    expect(client.frames.map((env) => env.kind)).toEqual(["ack", "blob.ok", "blob.done"]);
    expect(client.frames[1]).toMatchObject({ kind: "blob.ok", replyTo: id("e1"), blob });
    expect(client.frames[2]).toMatchObject({ kind: "blob.done", replyTo: id("e1"), blob });
    expect(client.blobs).toHaveLength(1);
    expect(client.blobs[0]!.byteLength).toBe(blob.size);
    expect(client.blobs[0]).toEqual(bytes);
    expect(createHash("sha256").update(client.blobs[0]!).digest("hex")).toBe(blob.sha256);
    expect(client.failures).toEqual([]);
  });

  test("a blob.get for an envelope the requester is not part of is refused", async () => {
    const { a, blob } = await withBlob();
    await a.spool.append(say("bob", "luxvtz", id("e2"), { blob }), 1_000);
    const client = await Client.connect("luxvtz", "rea", a.server.port);
    client.send(say("rea", "luxvtz", id("hello")));
    await client.until("ack");
    client.send({ id: id("g2"), kind: "blob.get", from: "rea", to: "luxvtz", hop: 0, replyTo: id("e2"), blob });
    expect(await client.until("blob.err")).toMatchObject({
      kind: "blob.err",
      replyTo: id("e2"),
      error: { code: "blob_unauthorized" },
    });
    expect(a.logs).toContain("rea: blob.get refused: blob_unauthorized");
  });

  test("a blob-bearing say pulls the blob from the sender through the outbound queue", async () => {
    // Both outbound queues are created after the servers, so the hooks read them lazily.
    let aOut!: Outbound;
    let bOut!: Outbound;
    const a = await node("luxvtz", "rea", { mode: "loopback" }, { sent: (envelopeId) => aOut.sent(envelopeId) });
    const b = await node("rea", "luxvtz", { mode: "loopback" }, {
      fetchBlob: (peerId, envelopeId, ref) => bOut.fetchBlob(peerId, envelopeId, ref),
    });
    const file = join(a.root, "note.bin");
    await writeFile(file, bytes);
    const blob = { ...(await a.blobs.putFile(file)), name: "note.bin" };
    const realSleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
    aOut = createOutbound({
      config: { ...a.config, peers: { rea: { host: "127.0.0.1", port: b.server.port, node: "rea.example", ask: "allow" } } },
      secrets: a.secrets,
      blobs: a.blobs,
      nowMs: () => 1_000,
      log: () => {},
      sleep: realSleep,
    });
    bOut = createOutbound({
      config: { ...b.config, peers: { luxvtz: { host: "127.0.0.1", port: a.server.port, node: "luxvtz.example", ask: "allow" } } },
      secrets: b.secrets,
      blobs: b.blobs,
      nowMs: () => 1_000,
      log: () => {},
      sleep: realSleep,
    });
    try {
      expect(await aOut.send("rea", say("luxvtz", "rea", id("e3"), { blob }), 5_000)).toEqual({ outcome: "delivered" });
      expect(b.stored.map((env) => env.id)).toEqual([id("e3")]);
      const arrived = await waitForValue(
        async () => readFile(b.blobs.pathFor(blob.sha256)).catch(() => undefined),
        "the blob to arrive on b",
      );
      expect(arrived).toEqual(bytes);
      expect(createHash("sha256").update(arrived).digest("hex")).toBe(blob.sha256);
    } finally {
      await aOut.close();
      await bOut.close();
    }
  });
});

describe("server tailnet identity", () => {
  async function tailnet(whois: (ip: string) => Promise<{ node: string }>): Promise<Node> {
    return node("luxvtz", "rea", { mode: "tailnet" }, { whois, address: "127.0.0.2", idleTimeoutMs: 2_000 });
  }

  test("a whois node that matches the configured peer node is admitted", async () => {
    const asked: string[] = [];
    const a = await tailnet(async (ip) => {
      asked.push(ip);
      return { node: "Rea.Example." };
    });
    const client = await Client.connect("luxvtz", "rea", a.server.port, "127.0.0.2");
    client.send(say("rea", "luxvtz", id("t1")));
    expect(await client.until("ack")).toMatchObject({ replyTo: id("t1") });
    expect(asked).toEqual(["127.0.0.1"]);
    expect(a.server.address).toBe("127.0.0.2");
  });

  test("a whois node that does not match is refused with peer_identity_mismatch", async () => {
    const a = await tailnet(async () => ({ node: "someone-else.example" }));
    const client = await Client.connect("luxvtz", "rea", a.server.port, "127.0.0.2");
    client.send(say("rea", "luxvtz", id("t2")));
    const error = await client.until("error");
    expect(error).toMatchObject({ kind: "error", replyTo: id("t2"), error: { code: "peer_identity_mismatch" } });
    await client.closedNow();
    expect(a.stored).toEqual([]);
    expect(a.server.connections()).toBe(0);
  });

  test("a failing whois destroys the connection and nothing is processed", async () => {
    const a = await tailnet(() => Promise.reject(new PeerBusError("internal", "tailscale: exit 1")));
    const client = await Client.connect("luxvtz", "rea", a.server.port, "127.0.0.2");
    client.send(say("rea", "luxvtz", id("t3")));
    await client.closedNow();
    expect(client.frames).toEqual([]);
    expect(a.stored).toEqual([]);
    expect(a.server.connections()).toBe(0);
  });

  test("tailnet mode without a whois hook refuses every peer", async () => {
    const a = await node("luxvtz", "rea", { mode: "tailnet" }, { address: "127.0.0.2", idleTimeoutMs: 2_000 });
    const client = await Client.connect("luxvtz", "rea", a.server.port, "127.0.0.2");
    client.send(say("rea", "luxvtz", id("t4")));
    expect(await client.until("error")).toMatchObject({ error: { code: "peer_identity_mismatch" } });
    await client.closedNow();
    expect(a.stored).toEqual([]);
  });

  test("loopback mode never calls whois", async () => {
    let calls = 0;
    const a = await node("luxvtz", "rea", { mode: "loopback" }, {
      whois: async () => {
        calls += 1;
        return { node: "rea.example" };
      },
    });
    const client = await Client.connect("luxvtz", "rea", a.server.port);
    client.send(say("rea", "luxvtz", id("t5")));
    await client.until("ack");
    expect(calls).toBe(0);
    expect(a.server.address).toBe("127.0.0.1");
  });
});

describe("server bind", () => {
  test("tailnet mode refuses 0.0.0.0, :: and 127.0.0.1 before listening", async () => {
    for (const address of ["0.0.0.0", "::", "127.0.0.1"]) {
      await expect(node("luxvtz", "rea", { mode: "tailnet" }, { address })).rejects.toMatchObject({
        code: "unsupported",
        detail: `refusing to bind ${address}`,
      });
    }
  });

  test("tailnet mode without an address refuses to start", async () => {
    await expect(node("luxvtz", "rea", { mode: "tailnet" })).rejects.toMatchObject({
      code: "unsupported",
      detail: "tailnet mode needs the node's own Tailscale IPv4",
    });
  });

  test("an address that resolves to something else is refused after listening", async () => {
    // "localhost" is not an IP literal, so the OS picks an address that is not the requested one.
    await expect(node("luxvtz", "rea", { mode: "tailnet" }, { address: "localhost" })).rejects.toMatchObject({
      code: "internal",
      detail: "listen address mismatch",
    });
  });

  test("an ephemeral port reports the address the OS chose", async () => {
    const a = await node("luxvtz", "rea", { mode: "loopback" });
    expect(a.server.address).toBe("127.0.0.1");
    expect(a.server.port).toBeGreaterThan(0);
  });

  test("a port already in use fails the start", async () => {
    const a = await node("luxvtz", "rea", { mode: "loopback" });
    const config = { ...a.config, self: { id: "rea", listen: { mode: "loopback" as const, port: a.server.port } } };
    await expect(
      startServer({
        config,
        secrets: new Map([["luxvtz", SECRET]]),
        spool: a.spool,
        blobs: a.blobs,
        nowMs: () => 1_000,
        log: () => {},
        onAsk: async () => {},
      }),
    ).rejects.toMatchObject({ code: "EADDRINUSE" });
  });
});
