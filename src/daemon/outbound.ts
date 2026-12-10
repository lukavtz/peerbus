import { randomUUID } from "node:crypto";
import { connect as netConnect, type Socket } from "node:net";
import type { Envelope } from "../protocol/envelope.ts";
import { PeerBusError, type PeerBusCode } from "../protocol/errors.ts";
import { encodeFrame } from "../protocol/frame.ts";
import { CONNECT_TIMEOUT_MS, DEDUP_MAX, SEND_BACKOFF_MS } from "../protocol/limits.ts";
import { deriveKey } from "./auth.ts";
import type { BlobStore } from "./blobs.ts";
import type { Config } from "./config.ts";
import { codeOf, PeerLink, type Log } from "./peer-link.ts";
import type { BlobRef } from "./session.ts";

export type SendOutcome =
  | { outcome: "delivered" }
  | { outcome: "duplicate" }
  | { outcome: "pending"; id: string }
  | { outcome: "rejected"; code: PeerBusCode };

export type AskOutcome = { ok: true; text: string } | { ok: false; code: PeerBusCode };

export interface Outbound {
  /** Waits up to `waitMs` for the ack; after that the retries continue in the background. */
  send(peerId: string, env: Envelope, waitMs: number): Promise<SendOutcome>;
  ask(peerId: string, env: Envelope, timeoutMs: number): Promise<AskOutcome>;
  /** Pulls the blob of an envelope received from `peerId` and stores it under its digest. */
  fetchBlob(peerId: string, envelopeId: string, blob: BlobRef): Promise<void>;
  /** Blob-bearing envelopes this daemon sent; a sender serves a blob only for an envelope it can show. */
  sent(id: string): Envelope | undefined;
  close(): Promise<void>;
}

export interface OutboundOptions {
  readonly config: Config;
  readonly secrets: ReadonlyMap<string, Buffer>;
  readonly blobs: BlobStore;
  readonly nowMs: () => number;
  readonly log: Log;
  readonly sleep: (ms: number) => Promise<void>;
  readonly connect?: (options: { host: string; port: number }) => Socket;
  readonly connectTimeoutMs?: number;
}

type Answer =
  | { kind: "ack"; dup: boolean }
  | { kind: "error"; code: PeerBusCode }
  | { kind: "ask"; ok: true; text: string }
  | { kind: "ask"; ok: false; code: PeerBusCode };

interface Attempt {
  readonly id: string;
  /** The frame is built once: every retry is the same bytes. */
  readonly bytes: Buffer;
  readonly done: PromiseWithResolvers<Answer>;
  answered: boolean;
}

interface Fetch {
  readonly done: PromiseWithResolvers<void>;
}

interface RawSource {
  readonly chunks: AsyncIterable<Uint8Array>;
  push(chunk: Buffer): Promise<void>;
  end(): void;
}

/**
 * Hands chunks from the link to the store: `push` returns only after the store took the chunk
 * it pushed, so a slow disk throttles the socket instead of growing the heap. A push after the
 * consumer finished resolves too — the short stream is the caller's error to report.
 */
export function rawSource(): RawSource {
  const pending: Array<{ chunk: Buffer; taken: PromiseWithResolvers<void> }> = [];
  /** Settled by `end()` and by the iterator finishing, so neither a blocked push nor a lost consumer can stall the link. */
  const done = Promise.withResolvers<void>();
  let wake = Promise.withResolvers<void>();
  let ended = false;
  return {
    chunks: {
      async *[Symbol.asyncIterator]() {
        try {
          for (;;) {
            if (pending.length === 0) {
              if (ended) return;
              wake = Promise.withResolvers<void>();
              await wake.promise;
              continue;
            }
            const entry = pending.shift()!;
            entry.taken.resolve();
            yield entry.chunk;
          }
        } finally {
          done.resolve();
        }
      },
    },
    async push(chunk) {
      const entry = { chunk, taken: Promise.withResolvers<void>() };
      pending.push(entry);
      wake.resolve();
      await Promise.race([entry.taken.promise, done.promise]);
    },
    end() {
      ended = true;
      wake.resolve();
      done.resolve();
    },
  };
}

function toSend(answer: Answer): SendOutcome {
  switch (answer.kind) {
    case "ack":
      return { outcome: answer.dup ? "duplicate" : "delivered" };
    case "error":
      return { outcome: "rejected", code: answer.code };
    default:
      return { outcome: "rejected", code: "internal" };
  }
}

function toAsk(answer: Answer): AskOutcome {
  if (answer.kind === "ask") return answer.ok ? { ok: true, text: answer.text } : { ok: false, code: answer.code };
  return { ok: false, code: answer.kind === "error" ? answer.code : "internal" };
}

/** Resolves with the answer, or `undefined` once `ms` passed without one. */
async function within<T>(promise: Promise<T>, ms: number): Promise<T | undefined> {
  const timer = Promise.withResolvers<void>();
  const handle = setTimeout(() => timer.resolve(), ms);
  try {
    return await Promise.race([promise, timer.promise.then(() => undefined)]);
  } finally {
    clearTimeout(handle);
  }
}

function errorCode(error: unknown): string {
  return typeof error === "object" && error !== null && "code" in error ? String(error.code) : "";
}

export function createOutbound(options: OutboundOptions): Outbound {
  const { config, blobs, log } = options;
  const dial = options.connect ?? netConnect;
  const connectTimeoutMs = options.connectTimeoutMs ?? CONNECT_TIMEOUT_MS;
  const links = new Map<string, PeerLink>();
  const opening = new Map<string, Promise<PeerLink>>();
  const attempts = new Map<string, Attempt>();
  const fetches = new Map<string, Fetch>();
  const sent = new Map<string, Envelope>();
  let closed = false;

  const keyFor = (peerId: string): Buffer | undefined => {
    const secret = options.secrets.get(peerId);
    return secret === undefined ? undefined : deriveKey(secret, config.self.id, peerId, "frame-mac");
  };

  const dialOnce = (host: string, port: number): Promise<Socket> =>
    new Promise((resolve, reject) => {
      const socket = dial({ host, port });
      const failed = (error: Error): void => {
        socket.destroy();
        reject(error);
      };
      socket.setTimeout(connectTimeoutMs, () => failed(new PeerBusError("timeout", "connect timeout")));
      socket.once("error", failed);
      socket.once("connect", () => {
        socket.setTimeout(0);
        socket.removeListener("error", failed);
        resolve(socket);
      });
    });

  const connectLink = async (peerId: string): Promise<PeerLink> => {
    const peer = config.peers[peerId];
    if (peer === undefined || keyFor(peerId) === undefined) throw new PeerBusError("unknown_peer", "no such peer");
    let socket: Socket;
    try {
      socket = await dialOnce(peer.host, peer.port);
    } catch (error) {
      if (errorCode(error) !== "ENOTFOUND" || peer.ip === undefined) throw error;
      socket = await dialOnce(peer.ip, peer.port);
    }
    const link: PeerLink = new PeerLink({
      selfId: config.self.id,
      peerId,
      keyFor,
      socket,
      nowMs: options.nowMs,
      log,
      onEnvelope: async (env) => handle(peerId, link, env),
      onClose: (reason) => {
        if (links.get(peerId) === link) links.delete(peerId);
        log("info", `${peerId}: link closed (${reason})`);
      },
    });
    links.set(peerId, link);
    return link;
  };

  const open = (peerId: string): Promise<PeerLink> => {
    const existing = links.get(peerId);
    if (existing !== undefined && existing.alive) return Promise.resolve(existing);
    let pending = opening.get(peerId);
    if (pending === undefined) {
      pending = connectLink(peerId).finally(() => opening.delete(peerId));
      opening.set(peerId, pending);
    }
    return pending;
  };

  /** `blob.ok` must take the raw stream at once: the link refuses to parse anything else in its place. */
  const receive = (peerId: string, link: PeerLink, requestId: string, blob: BlobRef): void => {
    const fetch = fetches.get(requestId);
    if (fetch === undefined) {
      log("warn", `${peerId}: blob.ok for unknown id`);
      link.close("unsolicited blob.ok");
      return;
    }
    const source = rawSource();
    const raw = link.awaitRawBytes(blob.size, source.push);
    void (async () => {
      // The store reads while the link is still receiving; one that gives up first must not leave the link waiting for a consumer.
      const stored = blobs.receive(blob.sha256, blob.size, source.chunks, peerId);
      stored.catch(() => link.close("blob store refused the stream"));
      try {
        // Whichever fails first decides the code: the link for a broken stream, the store for a refused one.
        await Promise.race([raw, stored]);
        source.end();
        await stored;
        fetch.done.resolve();
      } catch (error) {
        source.end();
        fetch.done.reject(new PeerBusError(codeOf(error), "blob transfer failed"));
        link.close("blob transfer failed");
      }
    })();
  };

  const handle = (peerId: string, link: PeerLink, env: Envelope): void => {
    const replyTo = env.replyTo;
    if (env.kind === "blob.ok" && replyTo !== undefined && env.blob !== undefined) {
      receive(peerId, link, replyTo, env.blob);
      return;
    }
    if (env.kind === "blob.done") return;
    if (env.kind === "blob.err" && replyTo !== undefined) {
      const fetch = fetches.get(replyTo);
      if (fetch !== undefined) fetch.done.reject(new PeerBusError(env.error?.code ?? "internal", "blob refused"));
      return;
    }
    const attempt = replyTo === undefined ? undefined : attempts.get(replyTo);
    if (attempt === undefined) {
      log("warn", `${peerId}: ${env.kind} for unknown id`);
      return;
    }
    attempt.answered = true;
    attempts.delete(attempt.id);
    if (env.kind === "ack") attempt.done.resolve({ kind: "ack", dup: env.dup === true });
    else if (env.kind === "ask.reply") attempt.done.resolve({ kind: "ask", ok: true, text: env.text ?? "" });
    else if (env.kind === "ask.deny") {
      attempt.done.resolve({ kind: "ask", ok: false, code: env.error?.code ?? "consent_denied" });
    } else attempt.done.resolve({ kind: "error", code: env.error?.code ?? "internal" });
  };

  const pump = async (peerId: string, attempt: Attempt): Promise<void> => {
    for (let i = 0; i < SEND_BACKOFF_MS.length; i++) {
      try {
        const link = await open(peerId);
        await link.sendRaw(attempt.bytes);
      } catch (error) {
        log("warn", `${peerId}: attempt ${i + 1} failed: ${codeOf(error)}`);
      }
      if (attempt.answered) return;
      await options.sleep(SEND_BACKOFF_MS[i]!);
      if (attempt.answered) return;
    }
    attempts.delete(attempt.id);
    attempt.done.resolve({ kind: "error", code: "timeout" });
  };

  const deliver = (peerId: string, env: Envelope): Attempt => {
    const key = keyFor(peerId);
    if (key === undefined || config.peers[peerId] === undefined) throw new PeerBusError("unknown_peer", "no such peer");
    if (env.blob !== undefined) {
      sent.set(env.id, env);
      if (sent.size > DEDUP_MAX) sent.delete(sent.keys().next().value!);
    }
    const attempt: Attempt = { id: env.id, bytes: encodeFrame(env, key), done: Promise.withResolvers<Answer>(), answered: false };
    attempts.set(env.id, attempt);
    void pump(peerId, attempt);
    return attempt;
  };

  return {
    async send(peerId, env, waitMs) {
      if (closed) return { outcome: "rejected", code: "internal" };
      let attempt: Attempt;
      try {
        attempt = deliver(peerId, env);
      } catch (error) {
        return { outcome: "rejected", code: codeOf(error) };
      }
      const answer = await within(attempt.done.promise, waitMs);
      if (answer === undefined) return { outcome: "pending", id: env.id };
      return toSend(answer);
    },

    async ask(peerId, env, timeoutMs) {
      if (closed) return { ok: false, code: "internal" };
      let attempt: Attempt;
      try {
        attempt = deliver(peerId, env);
      } catch (error) {
        return { ok: false, code: codeOf(error) };
      }
      const answer = await within(attempt.done.promise, timeoutMs);
      if (answer !== undefined) return toAsk(answer);
      // Nothing came back: stop resending so a late reply cannot be spent on an abandoned ask.
      attempt.answered = true;
      attempts.delete(attempt.id);
      return { ok: false, code: "timeout" };
    },

    async fetchBlob(peerId, envelopeId, blob) {
      if (closed) throw new PeerBusError("internal", "outbound closed");
      // The answers carry the envelope id, so that is what a fetch is registered under.
      const inFlight = fetches.get(envelopeId);
      if (inFlight !== undefined) {
        await inFlight.done.promise;
        return;
      }
      const link = await open(peerId);
      const request: Envelope = {
        id: randomUUID(),
        kind: "blob.get",
        from: config.self.id,
        to: peerId,
        hop: 0,
        replyTo: envelopeId,
        blob,
      };
      const fetch: Fetch = { done: Promise.withResolvers<void>() };
      fetch.done.promise.catch(() => {});
      fetches.set(envelopeId, fetch);
      try {
        await link.send(request);
        await fetch.done.promise;
      } finally {
        fetches.delete(envelopeId);
      }
    },

    sent: (id) => sent.get(id),

    close() {
      closed = true;
      for (const link of links.values()) link.close("outbound closed");
      links.clear();
      for (const attempt of attempts.values()) {
        attempt.answered = true;
        attempt.done.resolve({ kind: "error", code: "internal" });
      }
      attempts.clear();
      for (const fetch of fetches.values()) fetch.done.reject(new PeerBusError("internal", "outbound closed"));
      fetches.clear();
      return Promise.resolve();
    },
  };
}
