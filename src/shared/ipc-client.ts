import { randomUUID } from "node:crypto";
import { createConnection, type Socket } from "node:net";
import { PeerBusError } from "../protocol/errors.ts";
import {
  encodeIpcFrame,
  IpcReader,
  isDaemonStatus,
  parseFrame,
  type AskFrame,
  type ClientFrame,
  type ClientKind,
  type DaemonFrame,
  type InboxFrame,
  type IpcFrame,
  type PullFrame,
  type SayFrame,
  type StatusRequest,
  type StopFrame,
  type WelcomeFrame,
} from "./ipc.ts";

export interface IpcIdentity {
  agent: string;
  kind: ClientKind;
  sessionId: string;
  pid: number;
}

/** Requests the daemon answers with a frame carrying the same `id`. */
export type RequestFrame = SayFrame | AskFrame | InboxFrame | PullFrame | StatusRequest | StopFrame;

interface Pending {
  resolve(frame: DaemonFrame): void;
  reject(error: PeerBusError): void;
  cancel(): void;
}

const NO_TOKEN = "0000000000000000000000000000000000000000000";

export class IpcClient {
  readonly #path: string;
  readonly #token: string;
  readonly #identity: IpcIdentity;
  readonly #reader = new IpcReader();
  readonly #pending = new Map<string, Pending>();
  #socket: Socket | undefined;
  #handler: ((frame: DaemonFrame) => void) | undefined;
  #onClose: (() => void) | undefined;
  #welcome: Promise<WelcomeFrame> | undefined;
  #welcomed = false;

  constructor(path: string, token: string, identity: IpcIdentity) {
    this.#path = path;
    this.#token = token;
    this.#identity = identity;
  }

  /** Sends `hello` as the first frame; resolves with `welcome`, rejects when the daemon refuses it. */
  connect(): Promise<WelcomeFrame> {
    this.#welcome ??= new Promise<WelcomeFrame>((resolve, reject) => {
      const socket = createConnection(this.#path);
      this.#socket = socket;
      const refused = (error: PeerBusError): void => {
        if (this.#welcomed) return;
        this.#fail(error);
        socket.destroy();
        reject(error);
      };
      socket.on("connect", () => socket.write(encodeIpcFrame(this.#hello())));
      socket.on("data", (chunk: Buffer) => this.#onData(chunk, resolve, refused));
      const failed = (error: PeerBusError): void => {
        // After the welcome nothing rejects, but the owner must learn that the socket died:
        // pending requests fail now, later frames are refused, and the owner reconnects.
        if (this.#welcomed) {
          this.#welcomed = false;
          this.#fail(error);
          this.#onClose?.();
          return;
        }
        this.#fail(error);
        refused(error);
      };
      socket.on("error", () => failed(new PeerBusError("internal", "ipc socket error")));
      socket.on("close", () => failed(new PeerBusError("internal", "ipc connection closed")));
    });
    return this.#welcome;
  }

  onFrame(handler: (frame: DaemonFrame) => void): void {
    this.#handler = handler;
  }

  /** The socket died after the welcome; a deliberate `close()` never reports it. */
  onClose(handler: () => void): void {
    this.#onClose = handler;
  }

  send(frame: ClientFrame): void {
    if (!this.#welcomed) throw new PeerBusError("internal", "not connected");
    this.#socket?.write(encodeIpcFrame(frame));
  }

  request(frame: RequestFrame, timeoutMs: number): Promise<DaemonFrame> {
    const id = frame.id ?? randomUUID();
    const { promise, resolve, reject } = Promise.withResolvers<DaemonFrame>();
    if (!this.#welcomed) {
      reject(new PeerBusError("internal", "not connected"));
      return promise;
    }
    const timer = setTimeout(() => {
      this.#pending.delete(id);
      reject(new PeerBusError("timeout", "ipc request timed out"));
    }, timeoutMs);
    this.#pending.set(id, { resolve, reject, cancel: () => clearTimeout(timer) });
    this.#socket?.write(encodeIpcFrame({ ...frame, id }));
    return promise;
  }

  /** Fails every pending request and half-closes, so a frame written just before still reaches the daemon. */
  close(): void {
    // Not a dropped connection: the socket events that follow must not be reported as one.
    this.#welcomed = false;
    this.#fail(new PeerBusError("internal", "ipc client closed"));
    this.#socket?.end();
  }

  #hello(): IpcFrame {
    return { t: "hello", token: this.#token.length > 0 ? this.#token : NO_TOKEN, ...this.#identity };
  }

  #onData(chunk: Buffer, onWelcome: (frame: WelcomeFrame) => void, onRefused: (error: PeerBusError) => void): void {
    let lines: Buffer[];
    try {
      lines = this.#reader.feed(chunk);
    } catch {
      this.#socket?.destroy();
      return;
    }
    for (const line of lines) {
      let frame: IpcFrame;
      try {
        frame = parseFrame(line);
      } catch {
        this.#socket?.destroy();
        return;
      }
      if (this.#welcomed) {
        this.#route(frame);
      } else if (frame.t === "welcome") {
        this.#welcomed = true;
        onWelcome(frame);
      } else if (frame.t === "hello") {
        onRefused(new PeerBusError("peer_identity_mismatch", "ipc token rejected"));
      } else {
        this.#socket?.destroy();
      }
    }
  }

  #route(frame: IpcFrame): void {
    if (frame.t === "reply" || frame.t === "inbox.items" || frame.t === "error" || isDaemonStatus(frame)) {
      const pending = frame.id === undefined ? undefined : this.#pending.get(frame.id);
      if (pending === undefined || frame.id === undefined) return;
      this.#pending.delete(frame.id);
      pending.cancel();
      pending.resolve(frame);
    } else if (frame.t === "mail" || frame.t === "ask.in") {
      this.#handler?.(frame);
    }
  }

  #fail(error: PeerBusError): void {
    for (const [id, pending] of this.#pending) {
      this.#pending.delete(id);
      pending.cancel();
      pending.reject(error);
    }
  }
}
