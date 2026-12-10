import { createHash, hkdfSync, randomBytes } from "node:crypto";
import type { Socket } from "node:net";
import { PeerBusError } from "../protocol/errors.ts";

const KEY_BYTES = 32;
const BASE64URL = /^[A-Za-z0-9_-]+$/;

export type KeyPurpose = "frame-mac";

/** HKDF extract+expand; symmetric in `a`/`b` so both peers derive the same key. */
export function deriveKey(secret: Buffer, a: string, b: string, purpose: KeyPurpose): Buffer {
  const info = `${purpose}|${[a, b].sort().join("|")}`;
  return Buffer.from(hkdfSync("sha256", secret, Buffer.from("peerbus/v1"), Buffer.from(info), KEY_BYTES));
}

export function generateSecret(): string {
  return randomBytes(KEY_BYTES).toString("base64url");
}

export function parseSecret(text: string): Buffer {
  if (!BASE64URL.test(text)) throw new PeerBusError("bad_envelope", "secret is not base64url");
  const bytes = Buffer.from(text, "base64url");
  // The decoder drops trailing bits and pads short input, so re-encoding is the only length check that holds.
  if (bytes.length !== KEY_BYTES || bytes.toString("base64url") !== text) {
    throw new PeerBusError("bad_envelope", `secret must be ${KEY_BYTES} base64url bytes`);
  }
  return bytes;
}

/** Log correlation only: never an input to authentication. */
export function secretFingerprint(key: Buffer): string {
  return createHash("sha256").update(key).digest("hex").slice(0, 8);
}

interface Waiter {
  resolve: () => void;
  reject: (error: Error) => void;
}

/** Serialized writes to one socket: at most one in flight, backpressure respected. */
export class SendQueue {
  readonly #socket: Socket;
  readonly #waiters: Waiter[] = [];
  #chain: Promise<void> = Promise.resolve();
  #pending = 0;
  #failure: PeerBusError | null = null;

  constructor(socket: Socket) {
    this.#socket = socket;
    socket.on("drain", this.#onDrain);
    socket.on("error", this.#onFail);
    socket.on("close", this.#onFail);
  }

  get pending(): number {
    return this.#pending;
  }

  write(buf: Buffer): Promise<void> {
    const failure = this.#failure;
    if (failure) return Promise.reject(failure);
    this.#pending += 1;
    const run = this.#chain.then(() => this.#send(buf));
    this.#chain = run.catch(() => {});
    return run.finally(() => {
      this.#pending -= 1;
    });
  }

  /** Fails everything queued and refuses new writes; the `error` listener stays so a late socket error cannot crash the process. */
  close(): void {
    this.#fail(new PeerBusError("internal", "send queue closed"));
  }

  async #send(buf: Buffer): Promise<void> {
    const failure = this.#failure;
    if (failure) throw failure;
    if (this.#socket.write(buf)) return;
    const { promise, resolve, reject } = Promise.withResolvers<void>();
    this.#waiters.push({ resolve, reject });
    await promise;
  }

  #fail(reason: PeerBusError): void {
    if (this.#failure) return;
    this.#failure = reason;
    for (const waiter of this.#waiters.splice(0)) waiter.reject(reason);
  }

  #onDrain = (): void => {
    for (const waiter of this.#waiters.splice(0)) waiter.resolve();
  };

  #onFail = (): void => {
    this.#fail(new PeerBusError("internal", "socket closed"));
  };
}
