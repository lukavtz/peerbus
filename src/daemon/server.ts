import { createServer, type Server, type Socket } from "node:net";
import type { Envelope } from "../protocol/envelope.ts";
import { PeerBusError, type PeerBusCode } from "../protocol/errors.ts";
import { MAX_ACCEPTS_PER_MIN, MAX_CONNS, MAX_CONNS_PER_PEER } from "../protocol/limits.ts";
import { deriveKey } from "./auth.ts";
import type { BlobStore } from "./blobs.ts";
import type { Config } from "./config.ts";
import { codeOf, PeerLink, type Log } from "./peer-link.ts";
import { createSessionState, routeEnvelope, type BlobRef, type SessionState } from "./session.ts";
import type { Spool } from "./spool.ts";
import { assertNodeMatches } from "./tailscale.ts";

const MINUTE_MS = 60_000;
const FORBIDDEN_BINDS: Record<string, true> = { "0.0.0.0": true, "::": true, "127.0.0.1": true };

export interface ServerOptions {
  readonly config: Config;
  readonly secrets: ReadonlyMap<string, Buffer>;
  readonly spool: Spool;
  readonly blobs: BlobStore;
  readonly nowMs: () => number;
  readonly log: Log;
  /** Tailnet mode only: resolves the tailnet node behind a remote address. */
  readonly whois?: (ip: string) => Promise<{ node: string }>;
  readonly onAsk: (env: Envelope, reply: (env: Envelope) => Promise<void>) => Promise<void>;
  readonly onStored?: (env: Envelope) => void;
  /** Pulls a missing blob from its sender; the outbound queue owns the request. */
  readonly fetchBlob?: (peerId: string, envelopeId: string, blob: BlobRef) => Promise<void>;
  /** Envelopes this daemon sent; a sender serves a blob only for an envelope it can show. */
  readonly sent?: (id: string) => Envelope | undefined;
  /** Overrides the address derived from the listen mode; tests use it to probe the tailnet bind check. */
  readonly address?: string;
  readonly idleTimeoutMs?: number;
}

export interface RunningServer {
  port: number;
  address: string;
  close(): Promise<void>;
  connections(): number;
}

/** One key per configured peer; an id without a secret has no key and can never authenticate. */
function keyResolver(options: ServerOptions): (peerId: string) => Buffer | undefined {
  const cache = new Map<string, Buffer>();
  return (peerId) => {
    const secret = options.secrets.get(peerId);
    if (secret === undefined || options.config.peers[peerId] === undefined) return undefined;
    let key = cache.get(peerId);
    if (key === undefined) {
      key = deriveKey(secret, options.config.self.id, peerId, "frame-mac");
      cache.set(peerId, key);
    }
    return key;
  };
}

function listenAddress(options: ServerOptions): string {
  const mode = options.config.self.listen.mode;
  if (mode === "loopback") return "127.0.0.1";
  const address = options.address;
  if (address === undefined) throw new PeerBusError("unsupported", "tailnet mode needs the node's own Tailscale IPv4");
  if (FORBIDDEN_BINDS[address] === true) throw new PeerBusError("unsupported", `refusing to bind ${address}`);
  return address;
}

function listen(server: Server, port: number, host: string): Promise<void> {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, () => {
      server.removeListener("error", reject);
      resolve();
    });
  });
}

export async function startServer(options: ServerOptions): Promise<RunningServer> {
  const { config, log } = options;
  const tailnet = config.self.listen.mode === "tailnet";
  const address = listenAddress(options);
  const state: SessionState = createSessionState();
  const keyFor = keyResolver(options);
  const links = new Set<PeerLink>();
  const pending = new Set<Socket>();
  const perPeer = new Map<string, number>();
  const accepted = new Map<string, number[]>();
  const server = createServer();
  server.maxConnections = MAX_CONNS;

  const refuse = (socket: Socket, code: PeerBusCode): void => {
    log("warn", `${socket.remoteAddress ?? "unknown"}: ${code}`);
    socket.destroy();
  };

  const identify = async (socket: Socket, peerId: string): Promise<void> => {
    if ((perPeer.get(peerId) ?? 0) >= MAX_CONNS_PER_PEER) throw new PeerBusError("rate_limited", "too many links");
    if (tailnet) {
      // The tailnet node behind the socket is the only identity check besides the MAC, and it runs before any frame is routed.
      const ip = socket.remoteAddress;
      const whois = options.whois;
      if (ip === undefined || whois === undefined) throw new PeerBusError("peer_identity_mismatch", "no whois");
      assertNodeMatches((await whois(ip)).node, config.peers[peerId]!.node);
    }
  };

  server.on("connection", (socket: Socket) => {
    // `remoteAddress` is a string on TCP sockets; anything else is not an address a limit can be keyed by.
    const ip = typeof socket.remoteAddress === "string" ? socket.remoteAddress : "unknown";
    const now = options.nowMs();
    const times = accepted.get(ip) ?? [];
    while (times.length > 0 && times[0]! <= now - MINUTE_MS) times.shift();
    if (times.length >= MAX_ACCEPTS_PER_MIN) {
      refuse(socket, "rate_limited");
      return;
    }
    times.push(now);
    accepted.set(ip, times);
    pending.add(socket);
    socket.on("close", () => pending.delete(socket));
    let link: PeerLink | undefined;
    link = new PeerLink({
      selfId: config.self.id,
      keyFor,
      socket,
      nowMs: options.nowMs,
      log,
      ...(options.idleTimeoutMs === undefined ? {} : { idleTimeoutMs: options.idleTimeoutMs }),
      onIdentified: async (peerId) => {
        try {
          await identify(socket, peerId);
        } catch (error) {
          // The MAC-authenticated peer is told the code; a failed whois is not an answer anyone should see, so it only drops.
          const code = codeOf(error);
          if (code === "peer_identity_mismatch" || code === "rate_limited") throw error;
          socket.destroy();
          throw new PeerBusError(code, "connection refused");
        }
        perPeer.set(peerId, (perPeer.get(peerId) ?? 0) + 1);
        links.add(link!);
      },
      onEnvelope: (env) =>
        routeEnvelope(
          {
            config,
            spool: options.spool,
            blobs: options.blobs,
            state,
            link: link!,
            nowMs: options.nowMs,
            log,
            onAsk: options.onAsk,
            ...(options.onStored === undefined ? {} : { onStored: options.onStored }),
            ...(options.fetchBlob === undefined ? {} : { fetchBlob: options.fetchBlob }),
            ...(options.sent === undefined ? {} : { sent: options.sent }),
          },
          env,
        ),
      onClose: (reason) => {
        pending.delete(socket);
        const peerId = link?.peerId;
        if (peerId === undefined || !links.delete(link!)) return;
        perPeer.set(peerId, Math.max(0, (perPeer.get(peerId) ?? 0) - 1));
        log("info", `${peerId}: link closed (${reason})`);
      },
    });
  });

  await listen(server, config.self.listen.port, address);
  const bound = server.address();
  if (bound === null || typeof bound === "string" || bound.address !== address) {
    server.close();
    throw new PeerBusError("internal", "listen address mismatch");
  }
  log("info", `listening on ${address}:${bound.port}`);

  return {
    port: bound.port,
    address: bound.address,
    connections: () => links.size,
    close: () =>
      new Promise((resolve) => {
        for (const socket of pending) socket.destroy();
        server.close(() => resolve());
      }),
  };
}
