import { mkdir, open, readFile, rm, writeFile, chmod } from "node:fs/promises";
import { join } from "node:path";
import { PeerBusError } from "../protocol/errors.ts";

export interface DaemonInfo {
  pid: number;
  ipcPath: string;
  ipcToken: string;
  listen: string;
  startedAt: number;
}

export interface Scheduler {
  setTimeout(fn: () => void, ms: number): { cancel(): void };
}

export const realScheduler: Scheduler = {
  setTimeout(fn, ms) {
    const handle = setTimeout(fn, ms);
    return { cancel: () => clearTimeout(handle) };
  },
};

const LOCK = "daemon.lock";
const READY = "daemon.json";

/** The lock is a pid file: a second daemon may only start once the recorded pid is gone. */
export class Lifecycle {
  readonly #root: string;
  readonly #nowMs: () => number;
  readonly #scheduler: Scheduler;

  constructor(root: string, nowMs: () => number, scheduler: Scheduler = realScheduler) {
    this.#root = root;
    this.#nowMs = nowMs;
    this.#scheduler = scheduler;
  }

  get lockPath(): string {
    return join(this.#root, "run", LOCK);
  }

  get readyPath(): string {
    return join(this.#root, "run", READY);
  }

  async acquire(): Promise<void> {
    await mkdir(join(this.#root, "run"), { recursive: true, mode: 0o700 });
    try {
      await this.#create();
      return;
    } catch (err) {
      if (!isCode(err, "EEXIST")) throw err;
    }
    const holder = await this.#lockHolder();
    if (holder === undefined || isAlive(holder)) {
      throw new PeerBusError("unsupported", "another peerbus daemon holds the lock");
    }
    await rm(this.lockPath, { force: true }); // the previous daemon died without releasing
    await this.#create();
  }

  async #create(): Promise<void> {
    const handle = await open(this.lockPath, "wx", 0o600);
    try {
      await handle.write(`${process.pid}\n`);
    } finally {
      await handle.close();
    }
  }

  async writeReady(info: Omit<DaemonInfo, "startedAt">): Promise<DaemonInfo> {
    const ready: DaemonInfo = { ...info, startedAt: this.#nowMs() };
    await writeFile(this.readyPath, `${JSON.stringify(ready)}\n`, { mode: 0o600 });
    await chmod(this.readyPath, 0o600); // `mode` is subject to umask
    return ready;
  }

  async readReady(): Promise<DaemonInfo | undefined> {
    try {
      const raw = JSON.parse(await readFile(this.readyPath, "utf8")) as Partial<DaemonInfo>;
      if (
        typeof raw.pid !== "number" ||
        typeof raw.ipcPath !== "string" ||
        typeof raw.ipcToken !== "string" ||
        typeof raw.listen !== "string" ||
        typeof raw.startedAt !== "number"
      ) {
        return undefined;
      }
      const ready: DaemonInfo = { pid: raw.pid, ipcPath: raw.ipcPath, ipcToken: raw.ipcToken, listen: raw.listen, startedAt: raw.startedAt };
      if (isAlive(ready.pid)) return ready;
      // A daemon that died without releasing would keep every reader offline for good: what it
      // left behind reads as no daemon at all, so the next caller starts one. A file that cannot
      // be parsed is left alone, because it may be the half-written record of a daemon starting.
      await rm(this.readyPath, { force: true });
      if ((await this.#lockHolder()) === ready.pid) await rm(this.lockPath, { force: true });
      return undefined;
    } catch {
      return undefined;
    }
  }

  async release(): Promise<void> {
    await Promise.all([this.readyPath, this.lockPath].map((path) => rm(path, { force: true, maxRetries: 3 })));
  }

  /** Exits after `ms` of continuous idleness; any activity restarts the countdown. */
  scheduleIdleExit(ms: number, isBusy: () => boolean, onExit: () => void): { cancel(): void } {
    let handle: { cancel(): void } | undefined;
    const arm = (): void => {
      handle = this.#scheduler.setTimeout(() => {
        if (isBusy()) arm();
        else onExit();
      }, ms);
    };
    arm();
    return {
      cancel: () => {
        handle?.cancel();
      },
    };
  }

  async #lockHolder(): Promise<number | undefined> {
    const text = await readFile(this.lockPath, "utf8").catch(() => "");
    const pid = Number.parseInt(text.trim(), 10);
    return Number.isInteger(pid) && pid > 0 ? pid : undefined;
  }
}

function isCode(err: unknown, code: string): boolean {
  return typeof err === "object" && err !== null && "code" in err && err.code === code;
}

/** A pid that is not running yields `ESRCH`; `EPERM` means it exists but belongs to someone else. */
export function isAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return !isCode(err, "ESRCH");
  }
}
