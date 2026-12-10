import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  resolveDaemonScript,
  startDaemon,
  type ChildLike,
  type SpawnFn,
  type SpawnOptions,
} from "../../../src/extension/daemon-spawn.ts";

const roots: string[] = [];

afterEach(async () => {
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

async function tempRoot(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "peerbus-spawn-"));
  roots.push(root);
  return root;
}

interface Spawned {
  command: string;
  args: readonly string[];
  options: SpawnOptions;
}

function recorder(throws?: Error): { spawn: SpawnFn; calls: Spawned[]; unref: () => number } {
  const calls: Spawned[] = [];
  let unrefed = 0;
  const spawn: SpawnFn = (command, args, options) => {
    calls.push({ command, args, options });
    if (throws !== undefined) throw throws;
    const child: ChildLike = { unref: () => (unrefed += 1) };
    return child;
  };
  return { spawn, calls, unref: () => unrefed };
}

describe("resolveDaemonScript", () => {
  test("prefers the bundled script", async () => {
    const root = await tempRoot();
    const bundled = join(root, "bundled.ts");
    const configured = join(root, "configured.ts");
    await writeFile(bundled, "");
    await writeFile(configured, "");
    expect(resolveDaemonScript({ bundled, configured })).toBe(bundled);
  });

  test("falls back to the configured script", async () => {
    const root = await tempRoot();
    const configured = join(root, "configured.ts");
    await writeFile(configured, "");
    expect(resolveDaemonScript({ bundled: join(root, "missing.ts"), configured })).toBe(configured);
  });

  test.each([null, "missing.ts"])("returns undefined when neither exists (%p)", async (configured) => {
    const root = await tempRoot();
    expect(resolveDaemonScript({ bundled: join(root, "missing.ts"), configured })).toBeUndefined();
  });
});

describe("startDaemon", () => {
  test("spawns detached with the log fds and unrefs the child", async () => {
    const root = await tempRoot();
    const fake = recorder();
    const logs: string[] = [];
    const result = await startDaemon({
      script: "/abs/main.ts",
      bunPath: "/usr/bin/bun",
      root,
      spawn: fake.spawn,
      waitReady: async () => true,
      log: (message) => logs.push(message),
    });
    expect(result).toEqual({ ok: true });
    expect(fake.calls).toHaveLength(1);
    expect(fake.calls[0]!.command).toBe("/usr/bin/bun");
    expect(fake.calls[0]!.args).toEqual(["/abs/main.ts", "serve"]);
    expect(fake.calls[0]!.options.detached).toBe(true);
    expect(fake.calls[0]!.options.windowsHide).toBe(true);
    expect(fake.calls[0]!.options.stdio[0]).toBe("ignore");
    expect(typeof fake.calls[0]!.options.stdio[1]).toBe("number");
    expect(fake.calls[0]!.options.stdio[2]).toBe(fake.calls[0]!.options.stdio[1]);
    expect(fake.unref()).toBe(1);
    expect(logs).toEqual(["peerbus: daemon is ready"]);
  });

  test.each([null, ""])("a missing bun (%p) is reported without spawning", async (bunPath) => {
    const fake = recorder();
    const result = await startDaemon({
      script: "/abs/main.ts",
      bunPath,
      root: await tempRoot(),
      spawn: fake.spawn,
      waitReady: async () => true,
      log: () => {},
    });
    expect(result).toEqual({ ok: false, reason: "bun-missing" });
    expect(fake.calls).toHaveLength(0);
  });

  test("a daemon that never becomes ready is reported", async () => {
    const root = await tempRoot();
    const fake = recorder();
    const result = await startDaemon({
      script: "/abs/main.ts",
      bunPath: "bun",
      root,
      spawn: fake.spawn,
      waitReady: async () => false,
      log: () => {},
    });
    expect(result).toEqual({ ok: false, reason: "not-ready" });
    expect(fake.unref()).toBe(1);
  });

  test("a failing spawn is contained and reported", async () => {
    const root = await tempRoot();
    const fake = recorder(Object.assign(new Error("ENOENT"), { code: "ENOENT" }));
    const logs: string[] = [];
    const result = await startDaemon({
      script: "/abs/main.ts",
      bunPath: "bun",
      root,
      spawn: fake.spawn,
      waitReady: async () => true,
      log: (message) => logs.push(message),
    });
    expect(result).toEqual({ ok: false, reason: "not-ready" });
    expect(logs).toEqual(["peerbus: cannot start the daemon: ENOENT"]);
  });

  test("an unopenable log is reported by its code", async () => {
    const root = await tempRoot();
    const blocker = join(root, "blocker");
    await writeFile(blocker, ""); // a file where the root directory should be
    const logs: string[] = [];
    const result = await startDaemon({
      script: "/abs/main.ts",
      bunPath: "bun",
      root: join(blocker, "nested"),
      spawn: recorder().spawn,
      waitReady: async () => true,
      log: (message) => logs.push(message),
    });
    expect(result).toEqual({ ok: false, reason: "not-ready" });
    expect(logs[0]).toStartWith("peerbus: cannot open the daemon log: ENO");
  });

  test("an error without a code is reported as internal", async () => {
    const root = await tempRoot();
    const logs: string[] = [];
    const result = await startDaemon({
      script: "/abs/main.ts",
      bunPath: "bun",
      root,
      spawn: recorder(new Error("plain")).spawn,
      waitReady: async () => true,
      log: (message) => logs.push(message),
    });
    expect(result).toEqual({ ok: false, reason: "not-ready" });
    expect(logs).toEqual(["peerbus: cannot start the daemon: internal"]);
  });
});
