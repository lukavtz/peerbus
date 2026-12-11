import { PeerBusError } from "../protocol/errors.ts";
import { IDLE_TIMEOUT_MS } from "../protocol/limits.ts";
import type { IpcIdentity, RequestFrame } from "../shared/ipc-client.ts";
import type { AskInFrame, ClientFrame, DaemonFrame, MailItem } from "../shared/ipc.ts";

export interface ReadyInfo {
  ipcPath: string;
  ipcToken: string;
}

/** The slice of `IpcClient` this wrapper needs, so tests never open a socket. */
export interface IpcLike {
  connect(): Promise<unknown>;
  onFrame(handler: (frame: DaemonFrame) => void): void;
  /** The socket died after the handshake; optional, so a scripted client need not implement it. */
  onClose?(handler: () => void): void;
  send(frame: ClientFrame): void;
  request(frame: RequestFrame, timeoutMs: number): Promise<DaemonFrame>;
  close(): void;
}

export interface ClientDeps {
  readReady(): Promise<ReadyInfo | undefined>;
  create(ipcPath: string, ipcToken: string, identity: IpcIdentity): IpcLike;
  identity: IpcIdentity;
  /** The host's managed timer; a raw timer could outlive the session. */
  schedule(fn: () => void, ms: number): void;
  log(message: string): void;
  onMail(item: MailItem): void;
  onAsk(frame: AskInFrame): void;
}

export const OFFLINE = "peerbus daemon is not connected";

const BACKOFF_MS = 250;
const BACKOFF_MAX_MS = 5_000;
/** A third of the daemon's idle window, so a lost beat is never the end of the connection. */
const HEARTBEAT_MS = IDLE_TIMEOUT_MS / 3;
/** The daemon reports a dropped connection through the requests it was answering. */
const DROPPED = /closed|socket error|not connected/;

export function codeOf(error: unknown): string {
  return error instanceof PeerBusError ? error.code : "internal";
}

function isDropped(error: unknown): boolean {
  return error instanceof PeerBusError && error.code === "internal" && DROPPED.test(error.detail ?? "");
}

export class PeerBusClient {
  readonly #deps: ClientDeps;
  readonly #pending: ClientFrame[] = [];
  #client: IpcLike | undefined;
  #attempt = 0;
  #closed = false;
  /** True while the one allowed beat is armed; a second one can never start. */
  #beating = false;
  /** Bumped by every drop, so a beat armed for a dead connection is void even if it still fires. */
  #beatEpoch = 0;

  constructor(deps: ClientDeps) {
    this.#deps = deps;
  }

  get connected(): boolean {
    return this.#client !== undefined;
  }

  /** Never rejects: a failure schedules a retry and leaves the tools reporting `unsupported`. */
  async connect(): Promise<void> {
    this.#closed = false;
    this.#attempt = 0;
    await this.#open();
  }

  async request(frame: RequestFrame, timeoutMs: number): Promise<DaemonFrame> {
    const client = this.#client;
    if (client === undefined) throw new PeerBusError("unsupported", OFFLINE);
    try {
      return await client.request(frame, timeoutMs);
    } catch (error) {
      // Already dropped by the close hook: one connection is gone, so one retry is enough.
      if (isDropped(error) && this.#client !== undefined) {
        this.#drop();
        this.#retry();
      }
      throw error;
    }
  }

  /** Fire and forget; a frame written while the handshake is in flight is flushed once it lands. */
  send(frame: ClientFrame): void {
    const client = this.#client;
    if (client === undefined) {
      if (!this.#closed) this.#pending.push(frame);
      return;
    }
    try {
      client.send(frame);
    } catch (error) {
      this.#deps.log(`peerbus: send failed: ${codeOf(error)}`);
      this.#drop();
      this.#retry();
    }
  }

  close(): void {
    this.#closed = true;
    this.#drop();
  }

  /**
   * Arms the single beat for the live connection. `schedule` has no cancel handle, so the armed
   * callback carries the epoch it was started in: after a drop or a close it is void and neither
   * sends nor re-arms.
   */
  #beat(): void {
    if (this.#closed || this.#beating) return;
    this.#beating = true;
    const epoch = this.#beatEpoch;
    this.#deps.schedule(() => {
      if (this.#closed || epoch !== this.#beatEpoch) return;
      this.#beating = false;
      this.send({ t: "ping" });
      // A ping that failed and dropped the connection must not re-arm for the dead one.
      if (this.#client !== undefined) this.#beat();
    }, HEARTBEAT_MS);
  }

  async #open(): Promise<void> {
    if (this.#closed) return;
    try {
      const ready = await this.#deps.readReady();
      if (ready === undefined) {
        this.#retry();
        return;
      }
      const client = this.#deps.create(ready.ipcPath, ready.ipcToken, this.#deps.identity);
      client.onFrame((frame) => this.#route(frame));
      // A socket that dies after the welcome is a dropped connection, not a silent one.
      client.onClose?.(() => {
        if (this.#client !== client) return;
        this.#drop();
        this.#retry();
      });
      try {
        await client.connect();
      } catch (error) {
        this.#deps.log(`peerbus: connect failed: ${codeOf(error)}`);
        client.close();
        this.#retry();
        return;
      }
      this.#client = client;
      this.#attempt = 0;
      for (const frame of this.#pending.splice(0)) this.send(frame);
      this.#beat();
    } catch (error) {
      this.#deps.log(`peerbus: connect failed: ${codeOf(error)}`);
      this.#retry();
    }
  }

  #retry(): void {
    if (this.#closed) return;
    const delay = Math.min(BACKOFF_MS * 2 ** this.#attempt, BACKOFF_MAX_MS);
    this.#attempt += 1;
    this.#deps.schedule(() => {
      void this.#open();
    }, delay);
  }

  #drop(): void {
    const client = this.#client;
    this.#client = undefined;
    this.#beating = false;
    this.#beatEpoch += 1;
    // An ack for a connection that is gone belongs to no one; the daemon re-queues the envelope.
    this.#pending.length = 0;
    client?.close();
  }

  /** A throw from a handler must not reach the session, so every dispatch is contained here. */
  #route(frame: DaemonFrame): void {
    try {
      if (frame.t === "mail") this.#deps.onMail(frame);
      else if (frame.t === "ask.in") this.#deps.onAsk(frame);
      else if (frame.t === "error") this.#deps.log(`peerbus: daemon reported ${frame.code}`);
    } catch (error) {
      this.#deps.log(`peerbus: handler failed: ${codeOf(error)}`);
    }
  }
}
