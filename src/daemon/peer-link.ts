import { randomUUID } from "node:crypto";
import type { Socket } from "node:net";
import { PEER_ID, type Envelope } from "../protocol/envelope.ts";
import { PeerBusError, type PeerBusCode } from "../protocol/errors.ts";
import { decodeFrame, encodeFrame, FrameReader } from "../protocol/frame.ts";
import { HANDSHAKE_TIMEOUT_MS, IDLE_TIMEOUT_MS, MAX_FRAMES_PER_MIN } from "../protocol/limits.ts";
import { SendQueue } from "./auth.ts";

export type Log = (level: "info" | "warn" | "error", message: string) => void;

export function codeOf(error: unknown): PeerBusCode {
  return error instanceof PeerBusError ? error.code : "internal";
}

export interface LinkOptions {
  readonly selfId: string;
  /** Outbound links know it up front; an inbound link takes it from the first frame's `from`. */
  readonly peerId?: string;
  /** The frame key of a peer id, or `undefined` when that id is not a configured peer. */
  readonly keyFor: (peerId: string) => Buffer | undefined;
  readonly socket: Socket;
  readonly nowMs: () => number;
  readonly log: Log;
  readonly onEnvelope: (env: Envelope) => Promise<void>;
  /** Runs once after the first frame's MAC verified and before that envelope is routed. */
  readonly onIdentified?: (peerId: string) => Promise<void>;
  readonly onClose: (reason: string) => void;
  readonly idleTimeoutMs?: number;
}

interface RawStream {
  remaining: number;
  readonly onChunk: (chunk: Buffer) => Promise<void> | void;
  readonly done: Promise<void>;
  readonly succeed: () => void;
  readonly fail: (error: Error) => void;
}

/** Set when a `blob.ok` frame is seen: its raw bytes must be taken before anything else is parsed. */
interface RawGate {
  readonly size: number;
  readonly promise: Promise<void>;
  entered: boolean;
  readonly settle: () => void;
}

const NEWLINE = 0x0a;
const WINDOW_MS = 60_000;
/** Every frame starts with this, so anything else after a raw stream means the stream was longer than announced. */
const FRAME_PREFIX = "PB/1 ";

function rawGate(size: number): RawGate {
  const deferred = Promise.withResolvers<void>();
  return { size, promise: deferred.promise, entered: false, settle: deferred.resolve };
}

/**
 * One authenticated TCP connection to one peer. Bytes are consumed strictly in arrival
 * order: after a `blob.ok` frame the next `size` bytes are raw and never parsed as frames.
 */
export class PeerLink {
  readonly remoteAddress: string | undefined;
  peerId: string;
  readonly #options: LinkOptions;
  readonly #socket: Socket;
  readonly #queue: SendQueue;
  readonly #reader = new FrameReader();
  readonly #idleMs: number;
  readonly #frames: number[] = [];
  #key: Buffer | undefined;
  #dead = false;
  #closed = false;
  #reason: string | undefined;
  #timer: Timer | undefined;
  #chain: Promise<void> = Promise.resolve();
  #gate: RawGate | undefined;
  #work: Promise<void> = Promise.resolve();
  #raw: RawStream | undefined;
  /** The bytes of `FRAME_PREFIX` seen after a raw stream; `undefined` when no frame is owed. */
  #prefix: Buffer | undefined;

  constructor(options: LinkOptions) {
    this.#options = options;
    this.#socket = options.socket;
    this.remoteAddress = options.socket.remoteAddress;
    this.peerId = options.peerId ?? "";
    this.#key = options.peerId === undefined ? undefined : options.keyFor(options.peerId);
    this.#idleMs = options.idleTimeoutMs ?? IDLE_TIMEOUT_MS;
    this.#queue = new SendQueue(options.socket);
    options.socket.on("data", this.#onData);
    // Socket events are queued behind the bytes already received, so a peer that closes right after its last frame is not cut off mid-frame.
    options.socket.on("error", () => this.#after("socket error"));
    options.socket.on("end", () => this.#after("peer closed"));
    options.socket.on("close", () => this.#after("peer closed"));
    // An unidentified link waits for the first frame, never longer than the idle window.
    this.#arm(Math.min(HANDSHAKE_TIMEOUT_MS, this.#idleMs), "timeout");
  }

  get alive(): boolean {
    return !this.#dead;
  }

  send(env: Envelope): Promise<void> {
    const key = this.#key;
    if (key === undefined) return Promise.reject(new PeerBusError("unknown_peer", "link is not identified"));
    return this.sendRaw(encodeFrame(env, key));
  }

  /** The idle clock covers our own slow transfers too, so it is re-armed when a write completes. */
  async sendRaw(bytes: Buffer): Promise<void> {
    await this.#queue.write(bytes);
    if (!this.#dead) this.#arm(this.#idleMs, "timeout");
  }

  /** Takes the raw byte stream announced by a `blob.ok` frame, then returns the link to frame mode. */
  awaitRawBytes(size: number, onChunk: (chunk: Buffer) => Promise<void> | void): Promise<void> {
    const gate = this.#gate;
    if (this.#dead || gate === undefined || gate.entered || gate.size !== size) {
      return Promise.reject(new PeerBusError("internal", "raw stream unavailable"));
    }
    const deferred = Promise.withResolvers<void>();
    this.#raw = {
      remaining: size,
      onChunk,
      done: deferred.promise,
      succeed: deferred.resolve,
      fail: deferred.reject,
    };
    gate.entered = true;
    gate.settle();
    return deferred.promise;
  }

  close(reason: string): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#dead = true;
    clearTimeout(this.#timer);
    this.#socket.destroy();
    this.#queue.close();
    this.#gate?.settle();
    this.#raw?.fail(new PeerBusError("bad_frame", "raw stream ended early"));
    this.#options.onClose(reason);
  }

  #arm(ms: number, reason: string): void {
    clearTimeout(this.#timer);
    this.#timer = setTimeout(() => this.close(this.#reason ?? reason), ms);
  }

  #onData = (chunk: Buffer): void => {
    this.#chain = this.#chain.then(() => this.#consume(chunk));
  };

  /** The socket is done; whatever was received before is handled first. */
  #after(reason: string): void {
    this.#chain = this.#chain.then(() => {
      if (this.#closed) return;
      const raw = this.#raw;
      if (this.#gate !== undefined && raw !== undefined && raw.remaining > 0) {
        this.#fail(new PeerBusError("bad_frame", "raw stream shorter than announced"), randomUUID());
        return;
      }
      this.close(this.#reason ?? reason);
    });
  }

  async #consume(chunk: Buffer): Promise<void> {
    let pos = 0;
    while (pos < chunk.byteLength && !this.#dead) {
      const gate = this.#gate;
      if (gate !== undefined) {
        // The handler of the `blob.ok` frame may still be deciding; nothing is parsed until it took the stream.
        await gate.promise;
        const raw = this.#raw;
        if (this.#dead || raw === undefined) return;
        const take = Math.min(raw.remaining, chunk.byteLength - pos);
        raw.remaining -= take;
        pos += take;
        await raw.onChunk(Buffer.from(chunk.subarray(pos - take, pos)));
        if (this.#dead) return;
        this.#arm(this.#idleMs, "timeout");
        if (raw.remaining > 0) continue;
        this.#raw = undefined;
        this.#gate = undefined;
        this.#prefix = Buffer.alloc(0);
        raw.succeed();
        // Frames after the blob wait for the handler that was storing it.
        await this.#work;
        continue;
      }
      const prefix = this.#prefix;
      if (prefix !== undefined) {
        const byte = chunk[pos]!;
        pos += 1;
        if (byte !== FRAME_PREFIX.charCodeAt(prefix.length)) {
          this.#fail(new PeerBusError("bad_frame", "raw stream longer than announced"), randomUUID());
          return;
        }
        const seen = Buffer.concat([prefix, Buffer.of(byte)]);
        if (seen.length < FRAME_PREFIX.length) {
          this.#prefix = seen;
          continue;
        }
        // The prefix belongs to the next frame line, so the reader is handed the bytes it missed.
        this.#prefix = undefined;
        this.#reader.feed(seen);
        continue;
      }
      const newline = chunk.indexOf(NEWLINE, pos);
      const end = newline === -1 ? chunk.byteLength : newline + 1;
      let lines: Buffer[];
      try {
        lines = this.#reader.feed(chunk.subarray(pos, end));
      } catch (error) {
        // An oversized line is never read to its end, so there is no frame left to answer.
        const code = codeOf(error);
        this.#options.log("warn", `${this.peerId || "unidentified"}: ${code}`);
        this.close(code);
        return;
      }
      pos = end;
      for (const line of lines) {
        if (!(await this.#handle(line))) return;
      }
    }
  }

  /** Returns false once the link rejected the frame and stopped accepting input. */
  async #handle(line: Buffer): Promise<boolean> {
    const identified = this.#key !== undefined;
    const fields = line.toString("latin1").split(" ");
    const from = fields[1] ?? "";
    const named = fields.length === 5 && PEER_ID.test(from);
    // An inbound link has no key until the first frame names its peer; that frame's MAC is the proof.
    const key = identified ? this.#key! : named ? this.#options.keyFor(from) : undefined;
    if (key === undefined) {
      const reason = named ? "unknown_peer" : "bad_frame";
      this.#options.log("warn", `unidentified: ${reason}`);
      this.close(reason);
      return false;
    }
    let env: Envelope;
    try {
      env = decodeFrame(line, key);
    } catch (error) {
      if (identified) this.#fail(error, randomUUID());
      else this.close(codeOf(error));
      return false;
    }
    this.#arm(this.#idleMs, "timeout");
    if (env.to !== this.#options.selfId || (identified && env.from !== this.peerId)) {
      this.#fail(new PeerBusError("bad_envelope", "frame identity does not match the link"), env.id);
      return false;
    }
    if (!identified) {
      this.peerId = env.from;
      this.#key = key;
      try {
        await this.#options.onIdentified?.(env.from);
      } catch (error) {
        this.#fail(error, env.id);
        return false;
      }
    }
    const now = this.#options.nowMs();
    while (this.#frames.length > 0 && this.#frames[0]! <= now - WINDOW_MS) this.#frames.shift();
    if (this.#frames.length >= MAX_FRAMES_PER_MIN) {
      this.#fail(new PeerBusError("rate_limited", "frame budget exceeded"), env.id);
      return false;
    }
    this.#frames.push(now);
    const blob = env.kind === "blob.ok" ? env.blob : undefined;
    if (blob === undefined) {
      try {
        await this.#options.onEnvelope(env);
      } catch (error) {
        this.#fail(error, env.id);
        return false;
      }
      return true;
    }
    // The raw bytes follow on the wire, so a failing handler may only close the link.
    const gate = rawGate(blob.size);
    this.#gate = gate;
    this.#work = this.#options.onEnvelope(env).catch((error: unknown) => this.close(codeOf(error)));
    await Promise.race([gate.promise, this.#work]);
    if (this.#dead) return false;
    if (!gate.entered) {
      this.#fail(new PeerBusError("bad_frame", "blob.ok was not followed by a raw stream"), env.id);
      return false;
    }
    return true;
  }

  /** Reports the code to an identified peer, ends the socket, then destroys it on flush or idle. */
  #fail(error: unknown, replyTo: string): void {
    const code = codeOf(error);
    if (this.#dead) return;
    this.#dead = true;
    this.#reason = code;
    this.#options.log("warn", `${this.peerId || "unidentified"}: ${code}`);
    this.#gate?.settle();
    this.#raw?.fail(new PeerBusError(code, "raw stream failed"));
    const key = this.#key;
    if (key === undefined || this.#socket.destroyed || this.#socket.writableEnded) {
      this.close(code);
      return;
    }
    const env: Envelope = {
      id: randomUUID(),
      kind: "error",
      from: this.#options.selfId,
      to: this.peerId,
      replyTo,
      hop: 0,
      error: { code, message: code },
    };
    this.#socket.end(encodeFrame(env, key), () => this.close(code));
    this.#arm(this.#idleMs, code);
  }
}
