import { afterEach, describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import peerbus, { type PeerBusDeps } from "../../../src/extension/index.ts";
import { fakeCtx, fakePi, type FakeCtx, type FakePi } from "./fake.ts";

const roots: string[] = [];

afterEach(async () => {
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

async function home(): Promise<PeerBusDeps["paths"]> {
  const root = await mkdtemp(join(tmpdir(), "peerbus-defaults-"));
  roots.push(root);
  return { root, config: join(root, "config.json"), keys: join(root, "keys") };
}

/** PeerBus with only `paths` injected: every other dependency is the production default. */
function defaults(paths: PeerBusDeps["paths"]): { pi: FakePi; host: FakeCtx; log: string[] } {
  const pi = fakePi();
  const host = fakeCtx({ mode: "tui" });
  const log: string[] = [];
  peerbus(pi.pi, { paths, log: (message) => log.push(message) });
  return { pi, host, log };
}

const CONFIG = JSON.stringify({
  self: { id: "rea", listen: { mode: "loopback", port: 9737 } },
  peers: {},
  daemon: { script: null },
});

/** The same, but without a `log` override, so the default logger is the one that runs. */
function withDefaultLog(paths: PeerBusDeps["paths"]): { pi: FakePi; host: FakeCtx } {
  const pi = fakePi();
  const host = fakeCtx({ mode: "tui" });
  peerbus(pi.pi, { paths });
  return { pi, host };
}

describe("production defaults", () => {
  test("a missing config file leaves the session offline", async () => {
    const fake = defaults(await home());
    await fake.pi.handlers.get("session_start")!(undefined, fake.host.ctx);
    expect(fake.host.notes[0]![0]).toContain("no config");
  });

  test("an invalid config file leaves the session offline", async () => {
    const paths = await home();
    await writeFile(paths.config, "{ not json");
    const fake = defaults(paths);
    await fake.pi.handlers.get("session_start")!(undefined, fake.host.ctx);
    expect(fake.host.notes[0]![0]).toContain("no config");
  });

  test("a daemon.json that points nowhere is read and the real client fails to connect", async () => {
    const paths = await home();
    await writeFile(paths.config, CONFIG);
    await mkdir(join(paths.root, "run"), { recursive: true });
    await writeFile(
      join(paths.root, "run", "daemon.json"),
      `${JSON.stringify({ pid: process.pid, ipcPath: join(paths.root, "run", "ipc.sock"), ipcToken: "t", listen: "127.0.0.1:9737", startedAt: 1 })}\n`,
    );
    const fake = defaults(paths);
    await fake.pi.handlers.get("session_start")!(undefined, fake.host.ctx);
    expect(fake.host.notes[0]![0]).toContain("the daemon is not answering");
    expect(fake.log[0]).toStartWith("peerbus: connect failed:");
    // The retry went through the managed timer and was never fired.
    expect(fake.host.timers).toHaveLength(1);
  });

  test("the default logger writes to the host logger", async () => {
    const paths = await home();
    await writeFile(paths.config, CONFIG);
    await mkdir(join(paths.root, "run"), { recursive: true });
    await writeFile(
      join(paths.root, "run", "daemon.json"),
      `${JSON.stringify({ pid: process.pid, ipcPath: join(paths.root, "run", "ipc.sock"), ipcToken: "t", listen: "127.0.0.1:9737", startedAt: 1 })}\n`,
    );
    const fake = withDefaultLog(paths);
    await fake.pi.handlers.get("session_start")!(undefined, fake.host.ctx);
    expect(fake.pi.logs[0]).toStartWith("peerbus: connect failed:");
  });
});
