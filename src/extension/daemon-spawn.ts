import { closeSync, existsSync, mkdirSync, openSync } from "node:fs";
import { join } from "node:path";

export interface SpawnOptions {
  detached: boolean;
  stdio: ["ignore", number, number];
  windowsHide: boolean;
}

export interface ChildLike {
  unref(): void;
}

export type SpawnFn = (command: string, args: readonly string[], options: SpawnOptions) => ChildLike;

export interface StartDeps {
  script: string;
  bunPath: string | null;
  root: string;
  spawn: SpawnFn;
  /** Polls for `daemon.json` through the host's managed timer; never a raw timer. */
  waitReady: (ms: number) => Promise<boolean>;
  log: (message: string) => void;
}

export type StartResult = { ok: true } | { ok: false; reason: "bun-missing" | "not-ready" };

export const READY_TIMEOUT_MS = 5_000;

/** The script shipped with the plugin wins; `daemon.script` covers a layout the plugin cannot see. */
export function resolveDaemonScript(paths: { bundled: string; configured: string | null }): string | undefined {
  if (existsSync(paths.bundled)) return paths.bundled;
  if (paths.configured !== null && existsSync(paths.configured)) return paths.configured;
  return undefined;
}

export async function startDaemon(deps: StartDeps): Promise<StartResult> {
  if (deps.bunPath === null || deps.bunPath.length === 0) return { ok: false, reason: "bun-missing" };
  let fd: number;
  try {
    mkdirSync(deps.root, { recursive: true, mode: 0o700 });
    fd = openSync(join(deps.root, "daemon.log"), "a");
  } catch (error) {
    deps.log(`peerbus: cannot open the daemon log: ${codeOf(error)}`);
    return { ok: false, reason: "not-ready" };
  }
  try {
    const child = deps.spawn(deps.bunPath, [deps.script, "serve"], {
      detached: true,
      stdio: ["ignore", fd, fd],
      windowsHide: true,
    });
    child.unref(); // the session must be able to exit without taking the daemon down
  } catch (error) {
    deps.log(`peerbus: cannot start the daemon: ${codeOf(error)}`);
    return { ok: false, reason: "not-ready" };
  } finally {
    closeSync(fd); // the child keeps its own duplicate
  }
  if (!(await deps.waitReady(READY_TIMEOUT_MS))) return { ok: false, reason: "not-ready" };
  deps.log("peerbus: daemon is ready");
  return { ok: true };
}

function codeOf(error: unknown): string {
  return typeof error === "object" && error !== null && "code" in error ? String(error.code) : "internal";
}
