import { randomUUID } from "node:crypto";
import { chmod, mkdir, readFile, writeFile } from "node:fs/promises";
import { homedir, userInfo } from "node:os";
import { basename, join } from "node:path";
import type { Envelope } from "../protocol/envelope.ts";
import { PeerBusError, type PeerBusCode } from "../protocol/errors.ts";
import { ASK_TIMEOUT_MS, DAEMON_IDLE_EXIT_MS, DEFAULT_PORT, IDLE_TIMEOUT_MS, SAY_TOOL_WAIT_MS } from "../protocol/limits.ts";
import { IpcClient, type RequestFrame } from "../shared/ipc-client.ts";
import type { DaemonFrame } from "../shared/ipc.ts";
import { generateSecret, parseSecret } from "./auth.ts";
import { BlobStore } from "./blobs.ts";
import { formatPairCode, loadConfig, parsePairCode, saveConfig, type Config } from "./config.ts";
import { ConsentGate } from "./consent.ts";
import { Dedup } from "./dedup.ts";
import { IpcServer, generateIpcToken, type Outbox } from "./ipc-server.ts";
import { Lifecycle, realScheduler, type DaemonInfo, type Scheduler } from "./lifecycle.ts";
// Type positions only: the real modules are loaded on demand by `serve`, never by a test.
import type { createOutbound } from "./outbound.ts";
import type { startServer } from "./server.ts";
import { Spool } from "./spool.ts";
import { defaultExec, selfIPv4, status, waitReady, whois, type Exec } from "./tailscale.ts";

export type Log = (level: "info" | "warn" | "error", message: string) => void;

export interface Paths {
  root: string;
  config: string;
  keys: string;
}

export type Command =
  | { name: "serve" }
  | { name: "status" }
  | { name: "pair" }
  | { name: "pair-add"; code: string }
  | { name: "send"; peer: string; text: string; agent?: string; file?: string }
  | { name: "ask"; peer: string; question: string; maxTokens?: number }
  | { name: "inbox"; limit?: number }
  | { name: "stop" }
  | { name: "help" };

export interface TransportHooks {
  paths: Paths;
  config: Config;
  spool: Spool;
  dedup: Dedup;
  blobs: BlobStore;
  consent: ConsentGate;
  /** Pushes a freshly spooled envelope to the routed IPC client. */
  deliver: (env: Envelope) => Promise<boolean>;
  nowMs: () => number;
  log: Log;
}

export interface Transport {
  outbox: Outbox;
  listen: string;
  connections(): number;
  close(): Promise<void>;
}

export interface DaemonDeps {
  /** The Tailscale CLI, for `pair` and for a tailnet bind. */
  exec: Exec;
  /** How long `tailscale wait` may take before a tailnet bind is refused. */
  tailnetWaitMs: number;
  /** Resolves when the daemon has closed its sockets, so `serve` knows when to exit. */
  onShutdown?: () => Promise<void> | void;
  /** `serve` stays up until this resolves; the real entry waits for the shutdown signal. */
  keepAlive?: () => Promise<void>;
  resolvePaths: () => Paths;
  nowMs: () => number;
  log: Log;
  platform: NodeJS.Platform;
  username: string;
  pid: number;
  scheduler: Scheduler;
  idleExitMs: number;
  /** How often the blob store evicts down to its quota. */
  gcIntervalMs: number;
  /** Injected by tests, which need a store with a small quota or a full disk. */
  createBlobStore?: (root: string) => BlobStore;
  /** Test seam: a spool with non-default limits. */
  createSpool?: (root: string, dedup: Dedup) => Spool;
  /** Injected by tests; `serve` uses the real transport when it is absent. */
  openTransport?: (hooks: TransportHooks) => Promise<Transport>;
  /** Injected by tests; `serve` loads the real outbound queue when it is absent. */
  createOutbound?: typeof createOutbound;
  /** Injected by tests; `serve` loads the real peer server when it is absent. */
  startServer?: typeof startServer;
}

export interface DaemonHandle {
  info: DaemonInfo;
  ipc: IpcServer;
  stop(): Promise<void>;
}

export interface CliDeps extends DaemonDeps {
  out: (line: string) => void;
}

const USAGE = `peerbus — private peer-to-peer mail for agents over Tailscale

usage:
  peerbus serve
  peerbus status
  peerbus pair
  peerbus pair-add <code>
  peerbus send <peer> <text> [--agent <name>] [--file <path>]
  peerbus ask <peer> <question> [--max-tokens <n>]
  peerbus inbox [--limit <n>]
  peerbus stop
  peerbus --help`;

const TAILNET_WAIT_MS = 30_000;
const GC_INTERVAL_MS = 600_000;

const POSITIONALS: Record<string, number> = {
  serve: 0,
  status: 0,
  pair: 0,
  "pair-add": 1,
  send: 2,
  ask: 2,
  inbox: 0,
  stop: 0,
};
const FLAGS: Record<string, Record<string, "string" | "int">> = {
  send: { "--agent": "string", "--file": "string" },
  ask: { "--max-tokens": "int" },
  inbox: { "--limit": "int" },
};

function fail(detail: string): never {
  throw new PeerBusError("bad_frame", detail);
}

function codeOf(err: unknown): PeerBusCode {
  return err instanceof PeerBusError ? err.code : "internal";
}

function intArg(text: string, flag: string): number {
  const value = Number(text);
  if (!/^[1-9]\d{0,8}$/.test(text) || !Number.isSafeInteger(value)) fail(`${flag} must be a positive integer`);
  return value;
}

export function parseArgs(argv: readonly string[]): Command {
  const name = argv[0] ?? "help";
  if (name === "--help" || name === "-h" || name === "help") return { name: "help" };
  const wanted = POSITIONALS[name];
  if (wanted === undefined) fail(`unknown command: ${name}`);
  const flags = FLAGS[name] ?? {};
  const values: Record<string, string | number> = {};
  const positional: string[] = [];
  for (let i = 1; i < argv.length; i++) {
    const arg = argv[i]!;
    const kind = flags[arg];
    if (kind === undefined) {
      if (arg.startsWith("-")) fail(`unknown flag for ${name}: ${arg}`);
      positional.push(arg);
      continue;
    }
    const value = argv[++i];
    if (value === undefined) fail(`${arg} needs a value`);
    values[arg] = kind === "int" ? intArg(value, arg) : value;
  }
  if (positional.length !== wanted) fail(`${name} takes ${wanted} argument(s)`);

  switch (name) {
    case "serve":
    case "status":
    case "pair":
    case "stop":
      return { name };
    case "pair-add":
      return { name, code: positional[0]! };
    case "send": {
      const command: Command = { name, peer: positional[0]!, text: positional[1]! };
      if (typeof values["--agent"] === "string") command.agent = values["--agent"];
      if (typeof values["--file"] === "string") command.file = values["--file"];
      return command;
    }
    case "ask": {
      const command: Command = { name, peer: positional[0]!, question: positional[1]! };
      if (typeof values["--max-tokens"] === "number") command.maxTokens = values["--max-tokens"];
      return command;
    }
    default: {
      const command: Command = { name: "inbox" };
      if (typeof values["--limit"] === "number") command.limit = values["--limit"];
      return command;
    }
  }
}

/** `PEERBUS_HOME` overrides the default `~/.peerbus`; nothing else reads the environment. */
export function resolvePaths(env: NodeJS.ProcessEnv = process.env, home: string = homedir()): Paths {
  const root = env["PEERBUS_HOME"] ?? join(home, ".peerbus");
  return { root, config: join(root, "config.json"), keys: join(root, "keys") };
}

export async function startDaemon(deps: DaemonDeps): Promise<DaemonHandle> {
  const paths = deps.resolvePaths();
  const config = await loadConfig(paths.config);
  const nowMs = deps.nowMs;
  const dedup = new Dedup(paths.root);
  await dedup.load(nowMs());
  const spool = deps.createSpool?.(paths.root, dedup) ?? new Spool(paths.root, dedup);
  const blobs = deps.createBlobStore?.(paths.root) ?? new BlobStore(paths.root);
  const lifecycle = new Lifecycle(paths.root, nowMs, deps.scheduler);
  await lifecycle.acquire();

  const openTransport = deps.openTransport ?? ((hooks: TransportHooks) => openRealTransport(hooks, deps));
  const startedAt = nowMs();
  let stopped = false;
  let idle: { cancel(): void } | undefined;
  let gcTimer: { cancel(): void } | undefined;
  let opened!: Transport;
  const stop = async (): Promise<void> => {
    if (stopped) return;
    stopped = true;
    idle?.cancel();
    gcTimer?.cancel();
    await ipc.close();
    await opened.close();
    await lifecycle.release();
    await deps.onShutdown?.();
  };

  // Quota eviction is the only thing that keeps a long-running daemon from filling the disk:
  // it runs once after startup, so a restart reclaims what the previous run left, then on a timer.
  const collect = async (): Promise<void> => {
    try {
      const removed = await blobs.gc(nowMs());
      if (removed > 0) deps.log("info", `blob gc removed ${removed} blob(s)`);
    } catch (err) {
      deps.log("warn", `blob gc failed: ${codeOf(err)}`);
    }
  };
  const scheduleGc = (): void => {
    if (stopped) return;
    gcTimer = deps.scheduler.setTimeout(() => {
      void collect().then(scheduleGc);
    }, deps.gcIntervalMs);
  };

  const ipc = new IpcServer({
    root: paths.root,
    token: generateIpcToken(),
    self: config.self.id,
    peers: Object.keys(config.peers),
    mode: config.self.listen.mode,
    platform: deps.platform,
    username: deps.username,
    nowMs,
    outbox: () => opened.outbox,
    mailbox: spool,
    status: () => ({
      listen: opened.listen,
      connections: opened.connections(),
      pid: deps.pid,
      startedAt,
    }),
    blobPath: async (sha256) => ((await blobs.has(sha256)) ? blobs.pathFor(sha256) : undefined),
    stageFile: async (path) => ({ ...(await blobs.putFile(path)), name: basename(path) }),
    onConsent: (id, allow) => {
      if (!consent.answer(id, allow)) deps.log("warn", `consent answer refused for ${id}`);
    },
    onReply: (id, ok, text, code) => {
      const result = ok && text !== undefined ? { ok: true as const, text } : { ok: false as const, code: code ?? "internal" };
      if (!consent.settle(id, result)) deps.log("warn", `reply refused for ${id}`);
    },
    onStop: () => void stop(),
    log: (message) => deps.log("info", message),
    scheduler: deps.scheduler,
    idleTimeoutMs: IDLE_TIMEOUT_MS,
    deliveryTimeoutMs: IDLE_TIMEOUT_MS,
  });

  const consent = new ConsentGate({
    policy: (peerId) => config.peers[peerId]?.ask ?? "deny",
    deliver: (frame) => ipc.pushAskIn(frame),
    node: (peerId) => config.peers[peerId]?.node ?? peerId,
    nowMs,
    log: (message) => deps.log("info", message),
  });

  let ipcPath = "";
  let ready: DaemonInfo;
  try {
    opened = await openTransport({
      paths,
      config,
      spool,
      dedup,
      blobs,
      consent,
      deliver: (env) => ipc.pushMail(env),
      nowMs,
      log: deps.log,
    });
    ipcPath = await ipc.start();
    ready = await lifecycle.writeReady({
      pid: deps.pid,
      ipcPath,
      ipcToken: ipc.token,
      listen: opened.listen,
    });
  } catch (err) {
    // A failed start must not leave the lock behind for the next attempt.
    await ipc.close();
    if (opened !== undefined) await opened.close();
    await lifecycle.release();
    throw err;
  }
  idle = lifecycle.scheduleIdleExit(
    deps.idleExitMs,
    () => ipc.clients > 0 || opened.connections() > 0,
    () => void stop(),
  );
  await collect();
  scheduleGc();
  deps.log("info", `listening on ${opened.listen}, ipc ${ipcPath}`);
  return { info: ready, ipc, stop };
}

/** The real wiring; its two factories come from `deps`, defaulting to the transport slice. */
async function openRealTransport(hooks: TransportHooks, deps: DaemonDeps): Promise<Transport> {
  const createOutbound = deps.createOutbound ?? (await import("./outbound.ts")).createOutbound;
  const startServer = deps.startServer ?? (await import("./server.ts")).startServer;
  // The bind address is resolved here, before any socket exists: no tailnet means no listener.
  const tailnet = hooks.config.self.listen.mode === "tailnet";
  let address = "127.0.0.1";
  if (tailnet) {
    await waitReady(deps.exec, deps.tailnetWaitMs);
    address = selfIPv4(await status(deps.exec));
  }
  const secrets = new Map<string, Buffer>();
  for (const peerId of Object.keys(hooks.config.peers)) {
    const text = await readFile(join(hooks.paths.keys, `${peerId}.key`), "utf8").catch(() => undefined);
    if (text !== undefined) secrets.set(peerId, parseSecret(text.trim()));
  }
  const outbound = createOutbound({
    config: hooks.config,
    secrets,
    blobs: hooks.blobs,
    nowMs: hooks.nowMs,
    log: hooks.log,
    sleep: (ms: number) => new Promise((resolve) => setTimeout(resolve, ms)),
  });
  const server = await startServer({
    config: hooks.config,
    secrets,
    spool: hooks.spool,
    blobs: hooks.blobs,
    nowMs: hooks.nowMs,
    log: hooks.log,
    address,
    ...(tailnet ? { whois: (ip: string) => whois(deps.exec, ip) } : {}),
    onAsk: async (env, reply) => {
      const answer = await hooks.consent.request(env);
      const response: Envelope = answer.ok
        ? { id: randomUUID(), kind: "ask.reply", from: hooks.config.self.id, to: env.from, hop: 0, replyTo: env.id, ok: true, text: answer.text }
        : {
            id: randomUUID(),
            kind: "ask.deny",
            from: hooks.config.self.id,
            to: env.from,
            hop: 0,
            replyTo: env.id,
            error: { code: answer.code, message: answer.code },
          };
      await reply(response);
    },
    onStored: (env) => {
      void hooks.deliver(env).catch((err: unknown) => hooks.log("error", `deliver failed: ${codeOf(err)}`));
    },
    // A blob that arrived without its bytes is pulled from the sender by the outbound queue, and
    // only after the free space is checked: a transfer that cannot fit must not start at all.
    fetchBlob: async (peerId, envelopeId, blob) => {
      if ((await hooks.blobs.freeSpace()) < blob.size) {
        hooks.log("warn", `${peerId}: blob fetch refused: blob_quota`);
        throw new PeerBusError("blob_quota", "not enough free space for the blob");
      }
      await outbound.fetchBlob(peerId, envelopeId, blob);
    },
    // A blob we sent is served to the peer that asks for it, even though it is not in our spool.
    sent: (id) => outbound.sent(id),
  });
  return {
    outbox: {
      send: async (peerId, env, waitMs) => {
        const result = await outbound.send(peerId, env, waitMs);
        if (result.outcome === "rejected") hooks.log("warn", `send to ${peerId} rejected: ${result.code}`);
        return result.outcome;
      },
      ask: (peerId, env, timeoutMs) => outbound.ask(peerId, env, timeoutMs),
    },
    listen: `${server.address}:${server.port}`,
    connections: () => server.connections(),
    close: async () => {
      await outbound.close();
      await server.close();
    },
  };
}

export function defaultDeps(tailscale = "tailscale"): CliDeps {
  const shutdown = Promise.withResolvers<void>();
  return {
    onShutdown: () => shutdown.resolve(),
    keepAlive: () => shutdown.promise,
    resolvePaths: () => resolvePaths(),
    nowMs: () => Date.now(),
    log: (level, message) => void process.stderr.write(`[peerbus] ${level}: ${message}\n`),
    platform: process.platform,
    username: userInfo().username,
    pid: process.pid,
    scheduler: realScheduler,
    idleExitMs: DAEMON_IDLE_EXIT_MS,
    gcIntervalMs: GC_INTERVAL_MS,
    tailnetWaitMs: TAILNET_WAIT_MS,
    out: (line) => void process.stdout.write(`${line}\n`),
    exec: (args) => defaultExec(tailscale, args),
  };
}

async function loadConfigOrBootstrap(deps: CliDeps, paths: Paths): Promise<Config> {
  try {
    return await loadConfig(paths.config);
  } catch (err) {
    if (!(err instanceof PeerBusError) || err.code !== "unsupported") throw err;
  }
  // First run: the tailnet node name becomes the peer id.
  const tailnet = await status(deps.exec);
  const label = (tailnet.selfDnsName ?? "").split(".")[0]?.toLowerCase() ?? "";
  if (!/^[a-z0-9][a-z0-9-]{0,31}$/.test(label)) {
    throw new PeerBusError("unsupported", "no config and no usable tailnet node name; run: tailscale up");
  }
  const config: Config = {
    self: { id: label, listen: { mode: "tailnet", port: DEFAULT_PORT } },
    peers: {},
    daemon: { script: null },
  };
  await saveConfig(paths.config, config);
  return config;
}

/**
 * The pair code carries the host, which for a tailnet peer is its IP, while `whois` answers with
 * the node's DNS name. In tailnet mode the node name is resolved locally from `tailscale status`,
 * which needs no connection to the peer; `whois` is the fallback when the status map has no entry.
 */
async function resolveNodeName(deps: CliDeps, host: string): Promise<string> {
  try {
    const peers = (await status(deps.exec)).peers;
    const found = peers.find((peer) => peer.ips.includes(host));
    if (found !== undefined && found.dnsName.length > 0) return found.dnsName;
  } catch {
    // No usable status: fall through to whois.
  }
  try {
    return (await whois(deps.exec, host)).node;
  } catch {
    // Nothing resolved the name; the host is the best guess and the first connection will say so.
    deps.log("warn", `pair-add: no tailnet node name for ${host}; storing the host`);
    return host;
  }
}

async function pairAdd(deps: CliDeps, paths: Paths, code: string): Promise<Record<string, unknown>> {
  const parsed = parsePairCode(code);
  const config = await loadConfig(paths.config);
  if (parsed.selfId === config.self.id) fail("pair code names this machine");
  // Loopback has no whois and nothing to verify against, so the host is the node name there.
  const node = config.self.listen.mode === "tailnet" ? await resolveNodeName(deps, parsed.host) : parsed.host;
  config.peers[parsed.selfId] = { host: parsed.host, port: parsed.port, node, ask: "confirm" };
  await saveConfig(paths.config, config);
  await mkdir(paths.keys, { recursive: true, mode: 0o700 });
  const keyFile = join(paths.keys, `${parsed.selfId}.key`);
  await writeFile(keyFile, `${parsed.secret}\n`, { mode: 0o600 });
  await chmod(keyFile, 0o600); // `mode` is subject to umask
  // The same secret travels back so both sides derive one frame key.
  const host = config.self.listen.mode === "loopback" ? "127.0.0.1" : selfIPv4(await status(deps.exec));
  return { paired: parsed.selfId, code: formatPairCode(config.self.id, host, config.self.listen.port, parsed.secret) };
}

async function viaIpc(deps: CliDeps, paths: Paths, send: (client: IpcClient) => Promise<DaemonFrame>): Promise<DaemonFrame> {
  const ready = await new Lifecycle(paths.root, deps.nowMs).readReady();
  if (ready === undefined) throw new PeerBusError("unsupported", "daemon is not running; start it with: peerbus serve");
  const client = new IpcClient(ready.ipcPath, ready.ipcToken, {
    agent: "cli",
    kind: "main",
    sessionId: randomUUID(),
    pid: deps.pid,
  });
  try {
    await client.connect();
    return await send(client);
  } finally {
    client.close();
  }
}

function describe(frame: DaemonFrame): Record<string, unknown> {
  switch (frame.t) {
    case "reply":
      return frame.outcome !== undefined ? { outcome: frame.outcome } : { ok: frame.ok, text: frame.text, code: frame.code };
    case "inbox.items": {
      // Mail addressed to another agent is reported, so an empty `items` never reads as an empty spool.
      const byAgent = new Map<string, number>();
      for (const entry of frame.skipped ?? []) byAgent.set(entry.agent, (byAgent.get(entry.agent) ?? 0) + 1);
      const addressed = [...byAgent].map(([agent, count]) => `${count} envelope${count === 1 ? "" : "s"} addressed to agent ${agent}`);
      return { items: frame.items, scanned: frame.scanned, truncated: frame.truncated, skipped: frame.skipped ?? [], addressed };
    }
    case "error":
      return { error: { code: frame.code, message: frame.message } };
    default:
      return { ...frame };
  }
}

function commandName(argv: readonly string[]): string {
  return argv[0] ?? "help";
}

export async function run(argv: readonly string[], deps: CliDeps): Promise<number> {
  try {
    const command = parseArgs(argv);
    if (command.name === "help") {
      deps.out(USAGE);
      return 0;
    }
    const paths = deps.resolvePaths();
    switch (command.name) {
      case "serve": {
        const handle = await startDaemon(deps);
        deps.out(JSON.stringify({ listening: handle.info.listen, ipc: handle.info.ipcPath, pid: handle.info.pid }));
        await deps.keepAlive?.();
        return 0;
      }
      case "pair": {
        const config = await loadConfigOrBootstrap(deps, paths);
        const host = config.self.listen.mode === "loopback" ? "127.0.0.1" : selfIPv4(await status(deps.exec));
        deps.out(JSON.stringify({ code: formatPairCode(config.self.id, host, config.self.listen.port, generateSecret()) }));
        return 0;
      }
      case "pair-add":
        deps.out(JSON.stringify(await pairAdd(deps, paths, command.code)));
        return 0;
      case "status":
      case "stop": {
        const frame = await viaIpc(deps, paths, (client) => client.request({ t: command.name }, 10_000));
        deps.out(JSON.stringify(describe(frame)));
        return frame.t === "error" ? 1 : 0;
      }
      case "send": {
        const frame = await viaIpc(deps, paths, (client) => {
          const say: RequestFrame = { t: "say", to: command.peer, text: command.text };
          if (command.agent !== undefined) say.agent = command.agent;
          if (command.file !== undefined) say.file = command.file;
          return client.request(say, SAY_TOOL_WAIT_MS + 5_000);
        });
        // Without `--agent` the daemon sends an inbox envelope: delivered, but it wakes nobody.
        deps.out(JSON.stringify({ ...describe(frame), kind: command.agent === undefined ? "inbox" : "say" }));
        return frame.t === "reply" && frame.ok ? 0 : 1;
      }
      case "ask": {
        const frame = await viaIpc(deps, paths, (client) => {
          const ask: RequestFrame = { t: "ask", to: command.peer, text: command.question };
          if (command.maxTokens !== undefined) ask.maxTokens = command.maxTokens;
          return client.request(ask, ASK_TIMEOUT_MS + 5_000);
        });
        deps.out(JSON.stringify(describe(frame)));
        return frame.t === "reply" && frame.ok ? 0 : 1;
      }
      case "inbox": {
        const frame = await viaIpc(deps, paths, async (client) => {
          const answer = await client.request({ t: "inbox", limit: command.limit ?? 50 }, 10_000);
          if (answer.t === "inbox.items" && answer.items.length > 0) {
            client.send({ t: "delivered", ids: answer.items.map((item) => item.envelope.id) });
          }
          return answer;
        });
        deps.out(JSON.stringify(describe(frame)));
        return frame.t === "inbox.items" ? 0 : 1;
      }
    }
  } catch (err) {
    const code = codeOf(err);
    const message = err instanceof PeerBusError ? (err.detail ?? code) : "unexpected failure";
    deps.out(JSON.stringify({ error: { code, message } }));
    // 2 means "this machine is not set up": no config, or no tailnet for a command that needs one.
    const needsSetup = commandName(argv) === "serve" || commandName(argv) === "pair" || commandName(argv) === "pair-add";
    return code === "unsupported" && needsSetup ? 2 : 1;
  }
}

if (import.meta.main) process.exit(await run(process.argv.slice(2), defaultDeps()));
