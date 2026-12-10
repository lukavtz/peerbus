import { createHmac, randomBytes, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { connect, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { deriveKey } from "../../../src/daemon/auth.ts";
import type { BlobStore } from "../../../src/daemon/blobs.ts";
import { saveConfig, type Config, type PeerConfig } from "../../../src/daemon/config.ts";
import type { IpcServer } from "../../../src/daemon/ipc-server.ts";
import type { DaemonInfo } from "../../../src/daemon/lifecycle.ts";
import { startDaemon, type DaemonHandle } from "../../../src/daemon/main.ts";
import { createOutbound, type Outbound, type SendOutcome } from "../../../src/daemon/outbound.ts";
import { startServer, type RunningServer } from "../../../src/daemon/server.ts";
import { Spool, type SpoolLimits } from "../../../src/daemon/spool.ts";
import type { Envelope } from "../../../src/protocol/envelope.ts";
import type { PeerBusCode } from "../../../src/protocol/errors.ts";
import { decodeFrame, encodeFrame } from "../../../src/protocol/frame.ts";
import { ASK_MAX_CONTEXT_BYTES, SAY_TOOL_WAIT_MS } from "../../../src/protocol/limits.ts";
import { IpcClient, type IpcIdentity } from "../../../src/shared/ipc-client.ts";
import type { ClientFrame, DaemonFrame } from "../../../src/shared/ipc.ts";

export type Answer = { ok: true; text: string } | { ok: false; code: PeerBusCode };

/**
 * One daemon in this process. `startDaemon` owns the composition; the harness only feeds it what a
 * test must control (clock, scheduler, bind port, retry sleep) and reads back the instances the real
 * wiring built.
 */
export interface TestNode {
  readonly id: string;
  readonly root: string;
  readonly info: DaemonInfo;
  readonly ipc: IpcServer;
  /** Every log line of the daemon and its transport, as `<level>: <message>`. */
  readonly logs: string[];
  /** The running daemon's own mailbox and blob store. */
  readonly spool: Spool;
  readonly blobs: BlobStore;
  readonly outbound: Outbound;
  /** The config the running daemon loaded; peer ports are patched once every node has bound. */
  readonly config: Config;
  /** The frame key this node shares with `peerId`. */
  key(peerId: string): Buffer;
  /** The pair secret this node holds for `peerId`. */
  secret(peerId: string): Buffer;
  /** A session on the real IPC socket; `hello` is answered with `welcome`. */
  ipcClient(identity?: Partial<IpcIdentity>): Promise<Session>;
  /** Sends over the node's own outbound queue and waits `waitMs` for the answer. */
  send(to: string, env?: Partial<Envelope>, waitMs?: number): Promise<SendOutcome>;
  ask(to: string, env?: Partial<Envelope>): Promise<Answer>;
}

/** A scripted extension session on the real IPC socket. */
export interface Session {
  readonly pushed: DaemonFrame[];
  readonly identity: IpcIdentity;
  send(frame: ClientFrame): void;
  /** The first pushed frame of this tag that arrives after the call. */
  next<T extends DaemonFrame["t"]>(tag: T): Promise<Extract<DaemonFrame, { t: T }>>;
  /** Every pushed frame of this tag, once at least `count` have arrived. */
  waitFor<T extends DaemonFrame["t"]>(tag: T, count?: number): Promise<Extract<DaemonFrame, { t: T }>[]>;
  request(frame: Parameters<IpcClient["request"]>[0], timeoutMs?: number): Promise<DaemonFrame>;
  close(): void;
}

/** A client that speaks the wire format directly, independent of `PeerLink`. */
export interface RawLink {
  readonly frames: Envelope[];
  /** Raw byte streams that followed a `blob.ok` frame. */
  readonly blobs: Buffer[];
  /** Frame lines that did not decode with this link's key; a refusal may be unreadable on purpose. */
  readonly undecodable: Buffer[];
  /** Resolves when the peer closed the connection. */
  readonly closed: Promise<void>;
  send(env: Envelope): void;
  /** Writes these exact bytes: a replay must be byte-identical. */
  write(bytes: Buffer): void;
  /** Signs an arbitrary body with the link key, so a frame the encoder refuses can still reach the wire. */
  sendBody(body: { from: string; to: string } & Record<string, unknown>): void;
  until(match: Envelope["kind"] | ((env: Envelope) => boolean)): Promise<Envelope>;
  pause(): void;
  resume(): void;
  destroy(): void;
}

export interface ClusterOptions {
  readonly ids?: readonly string[];
  /** The `ask` policy a node applies to asks from that peer; the default is `confirm`. */
  readonly ask?: Readonly<Record<string, PeerConfig["ask"]>>;
  /** Node ids nobody is paired with: they know every other node, but no node knows or holds a key for them. */
  readonly strangers?: readonly string[];
  /**
   * The outbound retry sleep. The default keeps the backoff shape (short waits first, long waits
   * later) with every wait capped at two seconds, so a full cycle is about twelve seconds instead of
   * the production 121. A flat, very short wait is not enough: a receiver whose disk is slow spends
   * two fsyncs storing one envelope, and a sender that gives up inside that window never sees the
   * ack it was waiting for.
   */
  readonly sleep?: (ms: number) => Promise<void>;
  /** Non-default spool limits for every node; a test that must reach compaction quickly lowers the threshold. */
  readonly spoolLimits?: SpoolLimits;
}

export interface Cluster {
  node(id: string): TestNode;
  port(id: string): number;
  /** The clock every node reads. */
  now(): number;
  /** Moves that clock forward: consent windows, rate windows and TTLs follow it. */
  advance(ms: number): void;
  until(predicate: () => boolean | Promise<boolean>, timeoutMs?: number, what?: string): Promise<void>;
  /** The envelopes waiting in a node's spool. */
  drain(node: TestNode): Promise<{ items: Envelope[]; scanned: number; truncated: boolean }>;
  /** A raw client that talks to `nodeId` as `peerId`; an impostor the node does not know needs its own `key`. */
  raw(nodeId: string, peerId: string, key?: Buffer): Promise<RawLink>;
  /** Stops a node; its peers' links and the raw links to it are dropped first so no server waits on them. */
  stop(node: TestNode): Promise<void>;
  /** Stops a node and starts it again over the same root and port. */
  restart(node: TestNode): Promise<TestNode>;
  /** Stops every node and removes every root; safe to call twice. */
  cleanup(): Promise<void>;
}

const NEWLINE = 0x0a;
const WAIT_MS = 2_000;

/** Rejects after `ms`, so a frame that never arrives fails the test with a message instead of hanging. */
export function deadline<T>(promise: Promise<T>, what: string, ms = WAIT_MS): Promise<T> {
  const timer = Promise.withResolvers<never>();
  const handle = setTimeout(() => timer.reject(new Error(`timed out waiting for ${what}`)), ms);
  return Promise.race([promise, timer.promise]).finally(() => clearTimeout(handle));
}

export function until(predicate: () => boolean | Promise<boolean>, timeoutMs = WAIT_MS, what = "condition"): Promise<void> {
  const expiry = Date.now() + timeoutMs;
  return (async () => {
    for (;;) {
      if (await predicate()) return;
      if (Date.now() > expiry) throw new Error(`timed out waiting for ${what}`);
      await Bun.sleep(1);
    }
  })();
}

function envelopeOf(from: string, to: string, env: Partial<Envelope>): Envelope {
  const envelope: Envelope = { id: randomUUID(), kind: "say", from, to, hop: 0, ...env };
  if (envelope.kind === "say" && envelope.agent === undefined) envelope.agent = "main";
  if (envelope.kind === "ask" && envelope.ask === undefined) {
    envelope.ask = { maxTokens: 512, maxContextBytes: ASK_MAX_CONTEXT_BYTES, timeoutMs: 5_000 };
  }
  return envelope;
}

/**
 * Boots daemons wired to each other over real loopback sockets. Every node binds port 0 and is
 * paired once the real ports are known, so no test ever names a fixed port.
 */
export async function startCluster(options: ClusterOptions = {}): Promise<Cluster> {
  const ids = [...(options.ids ?? ["a", "b"])];
  const sleep = options.sleep ?? ((ms: number) => Bun.sleep(Math.min(ms, 2_000)));
  const strangers = new Set(options.strangers ?? []);
  const clock = { offset: 0 };
  const roots = new Map<string, string>();
  const ports = new Map<string, number>();
  const pairs = new Map<string, string>();
  /** `${node}/${peer}` → the node that peer entry points at. */
  const targets = new Map<string, string>();
  const nodes = new Map<string, TestNode>();
  const handles = new Map<string, DaemonHandle>();
  const configs = new Map<string, Config>();
  const drops = new Map<string, () => Promise<void>>();
  const sessions = new Map<string, Session[]>();
  const links: Array<{ target: string; link: RawLink }> = [];
  const stopped = new Set<string>();

  const secretOf = (node: string, peer: string): Buffer => {
    const secret = pairs.get([node, peer].sort().join("/"));
    if (secret === undefined) throw new Error(`no pair secret for ${node} and ${peer}`);
    return Buffer.from(secret, "base64url");
  };

  for (const id of ids) {
    const root = await mkdtemp(join(tmpdir(), `peerbus-${id}-`));
    roots.set(id, root);
    await mkdir(join(root, "keys"), { recursive: true, mode: 0o700 });
    sessions.set(id, []);
    for (const other of ids) {
      if (other === id) continue;
      // A stranger is known to nobody: no key, no config entry, so its frames can never authenticate.
      if (strangers.has(other) && !strangers.has(id)) continue;
      const pair = [id, other].sort().join("/");
      const secret = pairs.get(pair) ?? randomBytes(32).toString("base64url");
      pairs.set(pair, secret);
      await writeFile(join(root, "keys", `${other}.key`), `${secret}\n`, { mode: 0o600 });
      targets.set(`${id}/${other}`, other);
    }
  }

  /** Rewrites the live config with the real ports, on disk and in the object the daemon reads. */
  const pair = async (id: string): Promise<void> => {
    const config = configs.get(id)!;
    config.self.listen.port = ports.get(id)!;
    for (const [peerId, peer] of Object.entries(config.peers)) {
      peer.port = ports.get(targets.get(`${id}/${peerId}`)!) ?? peer.port;
    }
    await saveConfig(join(roots.get(id)!, "config.json"), config);
  };

  const boot = async (id: string): Promise<TestNode> => {
    const root = roots.get(id)!;
    const peers: Record<string, PeerConfig> = {};
    for (const [peerId, target] of targets) {
      if (!peerId.startsWith(`${id}/`)) continue;
      const name = peerId.slice(id.length + 1);
      peers[name] = { host: "127.0.0.1", port: ports.get(target) ?? 1, node: `${name}.example`, ask: options.ask?.[name] ?? "confirm" };
    }
    // `parseConfig` rejects port 0, so the file carries a placeholder until the wrapper binds the real one.
    await saveConfig(join(root, "config.json"), {
      self: { id, listen: { mode: "loopback", port: ports.get(id) ?? 1 } },
      peers,
      daemon: { script: null },
    });

    const logs: string[] = [];
    let live!: Config;
    let server!: RunningServer;
    let spool!: Spool;
    let blobs!: BlobStore;
    let outbound!: Outbound;
    const handle = await startDaemon({
      exec: async () => {
        throw new Error("loopback mode must not call tailscale");
      },
      tailnetWaitMs: 0,
      gcIntervalMs: 600_000,
      resolvePaths: () => ({ root, config: join(root, "config.json"), keys: join(root, "keys") }),
      nowMs: () => Date.now() + clock.offset,
      log: (level, message) => void logs.push(`${level}: ${message}`),
      platform: process.platform,
      username: "test",
      pid: process.pid,
      // Delivery deadlines and the idle exit never fire on their own; tests move time through the clock.
      scheduler: { setTimeout: () => ({ cancel: () => {} }) },
      idleExitMs: 60_000,
      // Only when a test asks for it: the real limits stay the production ones.
      ...(options.spoolLimits === undefined ? {} : { createSpool: (dir, dedup) => new Spool(dir, dedup, options.spoolLimits) }),
      createOutbound: (outboundOptions) => {
        const build = (): Outbound => createOutbound({ ...outboundOptions, sleep });
        let current = build();
        // A stable handle over a replaceable queue: dropping the links must not stop the node from sending later.
        outbound = {
          send: (peerId, env, waitMs) => current.send(peerId, env, waitMs),
          ask: (peerId, env, timeoutMs) => current.ask(peerId, env, timeoutMs),
          fetchBlob: (peerId, envelopeId, blob) => current.fetchBlob(peerId, envelopeId, blob),
          sent: (envelopeId) => current.sent(envelopeId),
          close: () => current.close(),
        };
        drops.set(id, async () => {
          await current.close();
          current = build();
        });
        return outbound;
      },
      startServer: async (serverOptions) => {
        live = serverOptions.config;
        spool = serverOptions.spool;
        blobs = serverOptions.blobs;
        live.self.listen.port = ports.get(id) ?? 0;
        server = await startServer(serverOptions);
        return server;
      },
    });
    handles.set(id, handle);
    configs.set(id, live);
    ports.set(id, server.port);
    stopped.delete(id);
    await pair(id);

    const node: TestNode = {
      id,
      root,
      info: handle.info,
      ipc: handle.ipc,
      logs,
      spool,
      blobs,
      outbound,
      config: live,
      key: (peerId) => deriveKey(secretOf(id, peerId), id, peerId, "frame-mac"),
      secret: (peerId) => secretOf(id, peerId),
      ipcClient: (identity) => openSession(node, identity),
      send: (to, env = {}, waitMs = SAY_TOOL_WAIT_MS) => outbound.send(to, envelopeOf(id, to, env), waitMs),
      ask: (to, env = {}) => {
        const envelope = envelopeOf(id, to, { kind: "ask", ...env });
        return outbound.ask(to, envelope, envelope.ask!.timeoutMs);
      },
    };
    nodes.set(id, node);
    return node;
  };

  const openSession = async (node: TestNode, identity: Partial<IpcIdentity> = {}): Promise<Session> => {
    const full: IpcIdentity = {
      agent: identity.agent ?? "main",
      kind: identity.kind ?? "main",
      sessionId: identity.sessionId ?? randomUUID(),
      pid: identity.pid ?? process.pid,
    };
    const client = new IpcClient(node.info.ipcPath, node.info.ipcToken, full);
    const pushed: DaemonFrame[] = [];
    const waiters: Array<{ tag: string; from: number; count: number; resolve: (frames: DaemonFrame[]) => void }> = [];
    const hits = (tag: string, from: number): DaemonFrame[] => pushed.slice(from).filter((frame) => frame.t === tag);
    const settle = (): void => {
      for (let i = waiters.length - 1; i >= 0; i--) {
        const waiter = waiters[i]!;
        const found = hits(waiter.tag, waiter.from);
        if (found.length < waiter.count) continue;
        waiters.splice(i, 1);
        waiter.resolve(found);
      }
    };
    const wait = (tag: string, from: number, count: number): Promise<DaemonFrame[]> => {
      const found = hits(tag, from);
      if (found.length >= count) return Promise.resolve(found);
      const { promise, resolve } = Promise.withResolvers<DaemonFrame[]>();
      waiters.push({ tag, from, count, resolve });
      return deadline(promise, `${count} ${tag} frame(s)`);
    };
    client.onFrame((frame) => {
      pushed.push(frame);
      settle();
    });
    await client.connect();
    const session: Session = {
      pushed,
      identity: full,
      send: (frame) => client.send(frame),
      next: async (tag) => (await wait(tag, pushed.length, 1))[0] as Extract<DaemonFrame, { t: typeof tag }>,
      waitFor: async (tag, count = 1) => (await wait(tag, 0, count)) as Extract<DaemonFrame, { t: typeof tag }>[],
      request: (frame, timeoutMs = WAIT_MS) => client.request(frame, timeoutMs),
      close: () => client.close(),
    };
    sessions.get(node.id)!.push(session);
    return session;
  };

  const openRaw = async (nodeId: string, peerId: string, key = nodes.get(nodeId)!.key(peerId)): Promise<RawLink> => {
    const socket: Socket = connect({ host: "127.0.0.1", port: ports.get(nodeId)! });
    const closed = Promise.withResolvers<void>();
    const frames: Envelope[] = [];
    const blobs: Buffer[] = [];
    /** Frames that arrived but could not be decoded with this link's key. */
    const undecodable: Buffer[] = [];
    const waiters: Array<{ match: (env: Envelope) => boolean; resolve: (env: Envelope) => void }> = [];
    let buffer = Buffer.alloc(0);
    const feed = (chunk: Buffer): void => {
      buffer = Buffer.concat([buffer, chunk]);
      for (;;) {
        const newline = buffer.indexOf(NEWLINE);
        if (newline === -1) return;
        let env: Envelope;
        try {
          env = decodeFrame(buffer.subarray(0, newline + 1), key);
        } catch {
          undecodable.push(Buffer.from(buffer.subarray(0, newline + 1)));
          buffer = buffer.subarray(newline + 1);
          continue;
        }
        let end = newline + 1;
        const size = env.kind === "blob.ok" ? env.blob?.size : undefined;
        if (size !== undefined) {
          if (buffer.byteLength < end + size) return;
          blobs.push(Buffer.from(buffer.subarray(end, end + size)));
          end += size;
        }
        frames.push(env);
        buffer = buffer.subarray(end);
        for (let i = waiters.length - 1; i >= 0; i--) {
          if (!waiters[i]!.match(env)) continue;
          waiters.splice(i, 1)[0]!.resolve(env);
        }
      }
    };
    socket.on("data", (chunk: Buffer) => feed(chunk));
    socket.on("error", () => {});
    socket.on("close", () => closed.resolve());
    const connected = Promise.withResolvers<void>();
    socket.once("connect", connected.resolve);
    socket.once("error", connected.reject);
    await deadline(connected.promise, `a raw link to ${nodeId}`);
    const link: RawLink = {
      frames,
      blobs,
      undecodable,
      closed: closed.promise,
      send: (env) => void socket.write(encodeFrame(env, key)),
      write: (bytes) => void socket.write(bytes),
      sendBody: (body) => {
        const encoded = Buffer.from(JSON.stringify(body), "utf8").toString("base64url");
        const mac = createHmac("sha256", key).update(`${body.from} ${body.to} ${encoded}`, "ascii").digest("base64url");
        void socket.write(Buffer.from(`PB/1 ${body.from} ${body.to} ${mac} ${encoded}\n`, "ascii"));
      },
      until: (match) => {
        const test = typeof match === "function" ? match : (env: Envelope): boolean => env.kind === match;
        const hit = frames.find(test);
        if (hit !== undefined) return Promise.resolve(hit);
        const { promise, resolve } = Promise.withResolvers<Envelope>();
        waiters.push({ match: test, resolve });
        return deadline(promise, `a ${String(match)} frame`);
      },
      pause: () => socket.pause(),
      resume: () => socket.resume(),
      destroy: () => socket.destroy(),
    };
    links.push({ target: nodeId, link });
    return link;
  };

  const stop = async (node: TestNode): Promise<void> => {
    if (stopped.has(node.id)) return;
    for (let i = links.length - 1; i >= 0; i--) {
      if (links[i]!.target !== node.id) continue;
      links.splice(i, 1)[0]!.link.destroy();
    }
    for (const session of sessions.get(node.id) ?? []) session.close();
    sessions.set(node.id, []);
    for (const other of ids) if (other !== node.id) await drops.get(other)?.();
    stopped.add(node.id);
    await handles.get(node.id)!.stop();
  };

  const cluster: Cluster = {
    node: (id) => {
      const node = nodes.get(id);
      if (node === undefined) throw new Error(`no such node: ${id}`);
      return node;
    },
    port: (id) => ports.get(id)!,
    now: () => Date.now() + clock.offset,
    advance: (ms) => void (clock.offset += ms),
    until,
    drain: (node) => node.spool.undelivered(1_000),
    raw: openRaw,
    stop,
    restart: async (node) => {
      await stop(node);
      return boot(node.id);
    },
    cleanup: async () => {
      for (const entry of links.splice(0)) entry.link.destroy();
      for (const list of sessions.values()) for (const session of list) session.close();
      for (const id of ids) await drops.get(id)?.();
      for (const id of [...ids].reverse()) {
        if (stopped.has(id)) continue;
        stopped.add(id);
        await handles.get(id)!.stop().catch(() => {});
      }
      for (const root of roots.values()) await rm(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 20 }).catch(() => {});
    },
  };

  for (const id of ids) await boot(id);
  // A node booted before its peers cannot know their ports; every config is corrected once all have bound.
  for (const id of ids) await pair(id);
  return cluster;
}
