import { spawn, spawnSync, type ChildProcessWithoutNullStreams } from "node:child_process";
import { once } from "node:events";

/** One newline-delimited JSON object written by `omp --mode rpc` on stdout. */
export type RpcFrame = Record<string, unknown> & { type: string };

/** A command the helper sends on stdin; the response echoes `id`. */
export interface RpcCommand {
  type: string;
  id?: string;
  [key: string]: unknown;
}

export interface RpcResponse {
  command: string;
  success: boolean;
  data?: unknown;
  error?: string;
}

export interface RpcOptions {
  cwd: string;
  /** Absolute path to the extension file handed to `--extension`. */
  extension: string;
  /** Extra CLI arguments; `--mode rpc --no-ui` and the extension are always added. */
  args?: readonly string[];
  /** Extra environment entries; `PI_NO_TITLE` is always set. */
  env?: Readonly<Record<string, string>>;
}

export interface BinaryProbe {
  path: string | null;
  /** `undefined` when the binary ran; otherwise the verbatim reason it cannot be used. */
  reason: string | undefined;
}

const RESPONSE = "response";

/**
 * Resolves `omp` and proves it executes. A binary that is present but cannot run is reported
 * with its own stderr, so a broken install is never mistaken for a missing one.
 */
export function probeBinary(): BinaryProbe {
  const path = Bun.which("omp");
  if (path === null) return { path: null, reason: "omp is not in PATH (Bun.which(\"omp\") returned null)" };
  const run = spawnSync(path, ["--version"], { encoding: "utf8", windowsHide: true, timeout: 20_000 });
  if (run.error !== undefined) return { path, reason: `omp --version failed: ${run.error.message}` };
  if (run.status !== 0) return { path, reason: `omp --version exited ${run.status}: ${(run.stderr || run.stdout).trim()}` };
  return { path, reason: undefined };
}

/** A minimal `omp --mode rpc` client: reads stdout frames, writes stdin commands. */
export class RpcClient {
  readonly #child: ChildProcessWithoutNullStreams;
  readonly #frames: RpcFrame[] = [];
  readonly #responses = new Map<string, (frame: RpcFrame) => void>();
  readonly #waiters: { predicate: (frame: RpcFrame) => boolean; settle: () => void }[] = [];
  readonly #stderr: string[] = [];
  #pending = "";
  #nextId = 0;
  #exited = false;

  constructor(binary: string, options: RpcOptions) {
    this.#child = spawn(
      binary,
      ["--mode", "rpc", "--no-ui", "--extension", options.extension, ...(options.args ?? [])],
      {
        cwd: options.cwd,
        windowsHide: true,
        env: { ...process.env, PI_NO_TITLE: "1", ...options.env },
        stdio: ["pipe", "pipe", "pipe"],
      },
    ) as ChildProcessWithoutNullStreams;
    this.#child.stdout.setEncoding("utf8");
    this.#child.stdout.on("data", (chunk: string) => this.#onStdout(chunk));
    this.#child.stderr.setEncoding("utf8");
    this.#child.stderr.on("data", (chunk: string) => this.#stderr.push(chunk));
    this.#child.on("exit", () => {
      this.#exited = true;
      for (const waiter of this.#waiters.splice(0)) waiter.settle();
    });
  }

  get frames(): readonly RpcFrame[] {
    return this.#frames;
  }

  get stderr(): string {
    return this.#stderr.join("");
  }

  get exited(): boolean {
    return this.#exited;
  }

  /** Resolves once the `ready` frame has arrived; rejects with the process's own output when it never does. */
  async ready(timeoutMs: number): Promise<void> {
    await this.waitFor((frame) => frame["type"] === "ready", timeoutMs);
  }

  /** Frames received so far; a snapshot, so a caller may re-read it while the process keeps writing. */
  getEntries(): RpcFrame[] {
    return this.#frames.filter((frame) => frame["type"] !== "ready" && frame["type"] !== "available_commands_update");
  }

  /** Resolves when a frame satisfies `predicate`; the deadline is wall-clock and reports what it saw. */
  waitFor(predicate: (frame: RpcFrame) => boolean, timeoutMs: number): Promise<RpcFrame> {
    const seen = this.#frames.find(predicate);
    if (seen !== undefined) return Promise.resolve(seen);
    const { promise, resolve, reject } = Promise.withResolvers<RpcFrame>();
    const waiter = {
      predicate,
      settle: (): void => {
        clearTimeout(timer);
        const found = this.#frames.find(predicate);
        if (found === undefined) reject(new Error(`rpc wait timed out after ${timeoutMs} ms: ${this.#describe()}`));
        else resolve(found);
      },
    };
    const timer = setTimeout(() => {
      const index = this.#waiters.indexOf(waiter);
      if (index >= 0) this.#waiters.splice(index, 1);
      waiter.settle();
    }, timeoutMs);
    this.#waiters.push(waiter);
    return promise;
  }

  /** Sends a command and resolves with its response frame; `timeoutMs` bounds the wait. */
  async send(command: RpcCommand, timeoutMs: number): Promise<RpcFrame> {
    const id = command.id ?? `peerbus-${++this.#nextId}`;
    const { promise, resolve, reject } = Promise.withResolvers<RpcFrame>();
    const timer = setTimeout(() => {
      this.#responses.delete(id);
      reject(new Error(`rpc command ${command.type} timed out after ${timeoutMs} ms: ${this.#describe()}`));
    }, timeoutMs);
    this.#responses.set(id, (frame) => {
      clearTimeout(timer);
      resolve(frame);
    });
    this.#child.stdin.write(`${JSON.stringify({ ...command, id })}\n`);
    return promise;
  }

  /** `get_entries`: the canonical append history. */
  async entries(timeoutMs: number): Promise<Record<string, unknown>[]> {
    const answer = await this.send({ type: "get_entries" }, timeoutMs);
    const data = answer["data"] as { entries?: unknown } | undefined;
    if (!Array.isArray(data?.entries)) throw new Error(`get_entries returned no entries: ${JSON.stringify(answer)}`);
    return data.entries as Record<string, unknown>[];
  }

  /** Ends stdin, waits for the process, then destroys every pipe; safe to call twice. */
  async close(): Promise<void> {
    if (this.#exited) {
      this.#destroy();
      return;
    }
    const exited = once(this.#child, "exit");
    this.#child.stdin.end();
    const timer = setTimeout(() => this.#child.kill("SIGKILL"), 5_000);
    try {
      await exited;
    } finally {
      clearTimeout(timer);
      this.#destroy();
    }
  }

  #destroy(): void {
    this.#child.stdin.destroy();
    this.#child.stdout.destroy();
    this.#child.stderr.destroy();
    if (this.#child.exitCode === null && this.#child.signalCode === null) this.#child.kill("SIGKILL");
  }

  #onStdout(chunk: string): void {
    this.#pending += chunk;
    for (let index = this.#pending.indexOf("\n"); index >= 0; index = this.#pending.indexOf("\n")) {
      const line = this.#pending.slice(0, index).trim();
      this.#pending = this.#pending.slice(index + 1);
      if (line.length === 0) continue;
      let frame: RpcFrame;
      try {
        frame = JSON.parse(line) as RpcFrame;
      } catch {
        continue; // a truncated or non-JSON line is not a frame; the next one is read normally
      }
      this.#frames.push(frame);
      const id = frame["id"];
      if (frame["type"] === RESPONSE && typeof id === "string") {
        const pending = this.#responses.get(id);
        if (pending !== undefined) {
          this.#responses.delete(id);
          pending(frame);
        }
      }
      for (const waiter of this.#waiters.splice(0)) {
        if (waiter.predicate(frame)) waiter.settle();
        else this.#waiters.push(waiter);
      }
    }
  }

  #describe(): string {
    const seen = this.#frames.map((frame) => frame["type"]).join(",");
    const tail = this.#stderr.join("").trim().split("\n").slice(-5).join(" | ");
    return `frames=[${seen}] exited=${this.#exited} stderr=${tail}`;
  }
}

/** Response frames carrying `command` and `success`, typed for assertions. */
export function asResponse(frame: RpcFrame): RpcResponse {
  return frame as unknown as RpcResponse;
}
