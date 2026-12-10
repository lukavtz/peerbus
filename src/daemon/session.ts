import { randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";
import type { Envelope, EnvelopeKind } from "../protocol/envelope.ts";
import { PeerBusError } from "../protocol/errors.ts";
import {
  ASK_BUDGET_PER_HOUR,
  ASK_TIMEOUT_MAX_MS,
  BLOB_CHUNK_BYTES,
  MAX_BLOB_FETCHES_PER_MIN,
  MAX_CONCURRENT_BLOBS,
} from "../protocol/limits.ts";
import type { BlobStore } from "./blobs.ts";
import type { Config } from "./config.ts";
import { codeOf, type Log } from "./peer-link.ts";
import type { Spool } from "./spool.ts";

export type BlobRef = NonNullable<Envelope["blob"]>;

const MINUTE_MS = 60_000;
const HOUR_MS = 3_600_000;

/** State shared by every link of one daemon; the server owns it. */
export interface SessionState {
  /** ask id → the answer being produced, so a retried ask returns it instead of spending a side turn. */
  readonly asks: Map<string, { at: number; reply: Promise<Envelope> }>;
  readonly askAt: Map<string, number[]>;
  readonly fetchAt: Map<string, number[]>;
  readonly blobPeers: Set<string>;
  blobsActive: number;
}

export function createSessionState(): SessionState {
  return { asks: new Map(), askAt: new Map(), fetchAt: new Map(), blobPeers: new Set(), blobsActive: 0 };
}

/** The part of a link a reply needs; a `PeerLink` satisfies it. */
export interface ReplyLink {
  peerId: string;
  send(env: Envelope): Promise<void>;
  sendRaw(bytes: Buffer): Promise<void>;
}

export interface SessionOptions {
  readonly config: Config;
  readonly spool: Spool;
  readonly blobs: BlobStore;
  readonly state: SessionState;
  readonly link: ReplyLink;
  readonly nowMs: () => number;
  readonly log: Log;
  readonly onAsk: (env: Envelope, reply: (env: Envelope) => Promise<void>) => Promise<void>;
  readonly onStored?: (env: Envelope) => void;
  /** Pulls a missing blob from its sender; the outbound queue owns the request. */
  readonly fetchBlob?: (peerId: string, envelopeId: string, blob: BlobRef) => Promise<void>;
  /** Envelopes this daemon sent; a sender serves a blob only for an envelope it can show. */
  readonly sent?: (id: string) => Envelope | undefined;
}

interface Transfer {
  readonly path: string;
  readonly size: number;
  readonly done: () => void;
}

function reply(from: string, to: string, kind: EnvelopeKind, replyTo: string, extra: Partial<Envelope> = {}): Envelope {
  return { id: randomUUID(), kind, from, to, hop: 0, replyTo, ...extra };
}

function coded(code: PeerBusError["code"]): { code: PeerBusError["code"]; message: string } {
  return { code, message: code };
}

/** Drops the timestamps that fell out of a rolling window; the oldest is always first. */
export function prune(times: number[], cutoff: number): void {
  while (times.length > 0 && times[0]! <= cutoff) times.shift();
}

/** Reserves a transfer slot and proves the peer may have the blob. Nothing is written before it returns. */
async function openTransfer(options: SessionOptions, replyTo: string, blob: BlobRef): Promise<Transfer> {
  const { state, blobs, link } = options;
  const peer = link.peerId;
  const now = options.nowMs();
  const fetches = state.fetchAt.get(peer) ?? [];
  prune(fetches, now - MINUTE_MS);
  if (
    fetches.length >= MAX_BLOB_FETCHES_PER_MIN ||
    state.blobsActive >= MAX_CONCURRENT_BLOBS ||
    state.blobPeers.has(peer)
  ) {
    throw new PeerBusError("rate_limited", "blob transfer limit");
  }
  fetches.push(now);
  state.fetchAt.set(peer, fetches);
  state.blobsActive += 1;
  state.blobPeers.add(peer);
  const release = (): void => {
    state.blobsActive -= 1;
    state.blobPeers.delete(peer);
  };
  try {
    await blobs.authorize(replyTo, blob.sha256, peer, async (id) => (await options.spool.find(id)) ?? options.sent?.(id));
    const path = blobs.pathFor(blob.sha256);
    let size: number;
    try {
      size = (await stat(path)).size;
    } catch {
      throw new PeerBusError("internal", "blob is missing from the store");
    }
    blobs.pin(blob.sha256, replyTo);
    return { path, size, done: () => (blobs.unpin(blob.sha256, replyTo), release()) };
  } catch (error) {
    release();
    throw error;
  }
}

/** Routes one decoded envelope and answers it on the same link. */
export async function routeEnvelope(options: SessionOptions, env: Envelope): Promise<void> {
  const { link, config, state } = options;
  const self = config.self.id;
  const peer = link.peerId;
  const now = options.nowMs();
  switch (env.kind) {
    case "say":
    case "inbox": {
      let duplicate: boolean;
      try {
        duplicate = (await options.spool.append(env, now)).duplicate;
      } catch (error) {
        if (codeOf(error) !== "spool_full") throw error;
        await link.send(reply(self, peer, "error", env.id, { error: coded("spool_full") }));
        return;
      }
      await link.send(reply(self, peer, "ack", env.id, duplicate ? { dup: true } : {}));
      if (duplicate) return;
      options.onStored?.(env);
      const blob = env.blob;
      if (blob !== undefined && options.fetchBlob !== undefined && !(await options.blobs.has(blob.sha256))) {
        void options
          .fetchBlob(env.from, env.id, blob)
          .catch((error: unknown) => options.log("warn", `${peer}: blob fetch failed: ${codeOf(error)}`));
      }
      return;
    }
    case "ask": {
      const memo = state.asks.get(env.id);
      if (memo !== undefined) {
        await link.send(await memo.reply);
        return;
      }
      const times = state.askAt.get(peer) ?? [];
      prune(times, now - HOUR_MS);
      if (times.length >= ASK_BUDGET_PER_HOUR) {
        await link.send(reply(self, peer, "ask.deny", env.id, { error: coded("rate_limited") }));
        return;
      }
      times.push(now);
      state.askAt.set(peer, times);
      const answer = Promise.withResolvers<Envelope>();
      void options.onAsk(env, async (response) => void answer.resolve(response)).catch(answer.reject);
      state.asks.set(env.id, { at: now, reply: answer.promise });
      answer.promise.catch(() => state.asks.delete(env.id));
      for (const [id, entry] of state.asks) if (entry.at <= now - ASK_TIMEOUT_MAX_MS) state.asks.delete(id);
      await link.send(await answer.promise);
      return;
    }
    case "blob.get": {
      const replyTo = env.replyTo;
      const blob = env.blob;
      if (replyTo === undefined || blob === undefined) {
        throw new PeerBusError("bad_envelope", "blob.get requires replyTo and blob");
      }
      let transfer: Transfer;
      try {
        transfer = await openTransfer(options, replyTo, blob);
      } catch (error) {
        const code = codeOf(error);
        options.log("warn", `${peer}: blob.get refused: ${code}`);
        await link.send(reply(self, peer, "blob.err", replyTo, { error: coded(code) }));
        return;
      }
      // From here on the stream is committed: a failure must close the link, never answer blob.err mid-blob.
      try {
        const announced = { sha256: blob.sha256, size: transfer.size, name: blob.name };
        await link.send(reply(self, peer, "blob.ok", replyTo, { blob: announced }));
        for await (const chunk of createReadStream(transfer.path, { end: transfer.size - 1, highWaterMark: BLOB_CHUNK_BYTES })) {
          await link.sendRaw(chunk);
        }
        await link.send(reply(self, peer, "blob.done", replyTo, { blob: announced }));
      } finally {
        transfer.done();
      }
      return;
    }
    case "blob.done":
      if (env.blob !== undefined && env.replyTo !== undefined) options.blobs.unpin(env.blob.sha256, env.replyTo);
      return;
    case "error":
      options.log("warn", `${peer}: peer reported ${env.error?.code ?? "internal"}`);
      return;
    case "ack":
      // A server link carries no pending send: acks come back on the outbound link that carried the envelope.
      options.log("warn", `${peer}: ack for unknown id`);
      return;
    default:
      options.log("warn", `${peer}: unexpected ${env.kind}`);
  }
}
