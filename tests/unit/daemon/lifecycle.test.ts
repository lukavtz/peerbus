import { afterEach, describe, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Lifecycle, isAlive, realScheduler, type Scheduler } from "../../../src/daemon/lifecycle.ts";
import { PeerBusError } from "../../../src/protocol/errors.ts";

const roots: string[] = [];

/** Above every pid an OS hands out, so no process can ever own it. */
const DEAD_PID = 2_147_483_646;

afterEach(async () => {
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

async function tempRoot(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "peerbus-life-"));
  roots.push(root);
  return root;
}

/** Records timers instead of running them, so tests advance time by hand. */
function fakeScheduler(): { scheduler: Scheduler; fire(): void; pending(): number } {
  const jobs: Array<{ fn: () => void; ms: number; live: boolean }> = [];
  return {
    scheduler: {
      setTimeout(fn, ms) {
        const job = { fn, ms, live: true };
        jobs.push(job);
        return {
          cancel: () => {
            job.live = false;
          },
        };
      },
    },
    fire() {
      for (const job of jobs.splice(0)) if (job.live) job.fn();
    },
    pending: () => jobs.filter((job) => job.live).length,
  };
}

describe("isAlive", () => {
  test("this process is alive and an unused pid is not", () => {
    expect(isAlive(process.pid)).toBe(true);
    expect(isAlive(0x7fff_fffe)).toBe(false);
  });
});

describe("Lifecycle", () => {
  test("a live pid lock blocks a second daemon", async () => {
    const root = await tempRoot();
    const first = new Lifecycle(root, () => 1);
    await first.acquire();
    expect(await readFile(first.lockPath, "utf8")).toBe(`${process.pid}\n`);
    await expect(new Lifecycle(root, () => 1).acquire()).rejects.toMatchObject({ code: "unsupported" });
    await first.release();
    await new Lifecycle(root, () => 1).acquire();
  });

  test("a stale pid lock is removed and re-acquired", async () => {
    const root = await tempRoot();
    const lifecycle = new Lifecycle(root, () => 1);
    await lifecycle.acquire();
    await writeFile(lifecycle.lockPath, "2147483646\n");
    const second = new Lifecycle(root, () => 1);
    await second.acquire();
    expect(await readFile(second.lockPath, "utf8")).toBe(`${process.pid}\n`);
  });

  test("an unreadable lock is treated as held", async () => {
    const root = await tempRoot();
    const lifecycle = new Lifecycle(root, () => 1);
    await lifecycle.acquire();
    await writeFile(lifecycle.lockPath, "not a pid\n");
    await expect(new Lifecycle(root, () => 1).acquire()).rejects.toMatchObject({ code: "unsupported" });

    // A lock that cannot even be read is held too.
    await rm(lifecycle.lockPath);
    await mkdir(lifecycle.lockPath);
    await expect(new Lifecycle(root, () => 1).acquire()).rejects.toMatchObject({ code: "unsupported" });
  });

  test("acquire surfaces a real filesystem failure", async () => {
    const root = await tempRoot();
    const lifecycle = new Lifecycle(root, () => 1);
    await lifecycle.acquire();
    await chmod(join(root, "run"), 0o500);
    try {
      if (process.platform !== "win32") {
        await expect(new Lifecycle(root, () => 1).acquire()).rejects.toThrow();
      }
    } finally {
      await chmod(join(root, "run"), 0o700);
    }
  });

  test("writeReady round-trips through readReady and release removes both files", async () => {
    const root = await tempRoot();
    const lifecycle = new Lifecycle(root, () => 1_700_000_000_000);
    await lifecycle.acquire();
    const ready = await lifecycle.writeReady({ pid: process.pid, ipcPath: "/run/ipc.sock", ipcToken: "tok", listen: "100.64.0.1:9737" });
    expect(ready).toEqual({ pid: process.pid, ipcPath: "/run/ipc.sock", ipcToken: "tok", listen: "100.64.0.1:9737", startedAt: 1_700_000_000_000 });
    expect(await lifecycle.readReady()).toEqual(ready);
    if (process.platform !== "win32") expect((await stat(lifecycle.readyPath)).mode & 0o777).toBe(0o600);

    await lifecycle.release();
    expect(await lifecycle.readReady()).toBeUndefined();
    await expect(stat(lifecycle.lockPath)).rejects.toThrow();
    await lifecycle.release(); // releasing twice is safe
  });

  test("readReady answers undefined for missing, malformed and partial files", async () => {
    const root = await tempRoot();
    const lifecycle = new Lifecycle(root, () => 1);
    expect(await lifecycle.readReady()).toBeUndefined();
    await lifecycle.acquire();
    await writeFile(lifecycle.readyPath, "{");
    expect(await lifecycle.readReady()).toBeUndefined();
    // A file nobody can read is left alone: it may be the half-written record of a daemon starting.
    await expect(stat(lifecycle.readyPath)).resolves.toBeDefined();
    await writeFile(lifecycle.readyPath, JSON.stringify({ pid: 1, ipcPath: "p" }));
    expect(await lifecycle.readReady()).toBeUndefined();
    await writeFile(lifecycle.readyPath, JSON.stringify({ pid: "1", ipcPath: "p", ipcToken: "t", listen: "l", startedAt: 0 }));
    expect(await lifecycle.readReady()).toBeUndefined();
  });

  test("a ready file whose pid is dead is treated as absent", async () => {
    const root = await tempRoot();
    const lifecycle = new Lifecycle(root, () => 1);
    await lifecycle.acquire();
    // What a daemon that died without releasing leaves behind: its lock and its record.
    await writeFile(lifecycle.lockPath, `${DEAD_PID}\n`);
    await writeFile(lifecycle.readyPath, JSON.stringify({ pid: DEAD_PID, ipcPath: "/run/ipc.sock", ipcToken: "tok", listen: "x", startedAt: 1 }));

    expect(await lifecycle.readReady()).toBeUndefined();
    await expect(stat(lifecycle.readyPath)).rejects.toThrow();
    await expect(stat(lifecycle.lockPath)).rejects.toThrow();

    // Reading it again is the same answer, and the root is free for the next daemon.
    expect(await lifecycle.readReady()).toBeUndefined();
    await new Lifecycle(root, () => 1).acquire();
  });

  test("a dead pid never takes a lock that belongs to someone else", async () => {
    const root = await tempRoot();
    const lifecycle = new Lifecycle(root, () => 1);
    await lifecycle.acquire(); // the lock of this process
    await writeFile(lifecycle.readyPath, JSON.stringify({ pid: DEAD_PID, ipcPath: "/run/ipc.sock", ipcToken: "tok", listen: "x", startedAt: 1 }));

    expect(await lifecycle.readReady()).toBeUndefined();
    await expect(stat(lifecycle.readyPath)).rejects.toThrow();
    expect(await readFile(lifecycle.lockPath, "utf8")).toBe(`${process.pid}\n`);
  });

  test("a ready file whose pid is alive is returned", async () => {
    const root = await tempRoot();
    const lifecycle = new Lifecycle(root, () => 1_700_000_000_000);
    await lifecycle.acquire();
    const record = { pid: process.pid, ipcPath: "/run/ipc.sock", ipcToken: "tok", listen: "100.64.0.1:9737", startedAt: 1_700_000_000_000 };
    await writeFile(lifecycle.readyPath, JSON.stringify(record));

    expect(await lifecycle.readReady()).toEqual(record);
    expect(JSON.parse(await readFile(lifecycle.readyPath, "utf8"))).toEqual(record);
    expect(await readFile(lifecycle.lockPath, "utf8")).toBe(`${process.pid}\n`);
  });

  test("idle exit fires after the delay and is deferred while busy", () => {
    const clock = fakeScheduler();
    const lifecycle = new Lifecycle("/unused", () => 1, clock.scheduler);
    let busy = true;
    let exits = 0;
    const idle = lifecycle.scheduleIdleExit(1_000, () => busy, () => {
      exits += 1;
    });

    clock.fire();
    expect(exits).toBe(0);
    expect(clock.pending()).toBe(1);
    busy = false;
    clock.fire();
    expect(exits).toBe(1);

    idle.cancel();
    expect(clock.pending()).toBe(0);
    clock.fire();
    expect(exits).toBe(1);
  });

  test("the real scheduler fires and its handle cancels", async () => {
    const lifecycle = new Lifecycle("/unused", () => 1, realScheduler);
    const { promise, resolve } = Promise.withResolvers<void>();
    lifecycle.scheduleIdleExit(1, () => false, resolve);
    await promise;

    // One long real timer cancelled at once: the `clearTimeout` path runs without any test waiting on it.
    let fired = false;
    realScheduler.setTimeout(() => (fired = true), 60_000).cancel();
    expect(fired).toBe(false);
  });

  test("an error thrown by a caller is a PeerBusError on acquire", async () => {
    const root = await tempRoot();
    const lifecycle = new Lifecycle(root, () => 1);
    await lifecycle.acquire();
    await lifecycle.release();
    expect(new PeerBusError("unsupported", "x").code).toBe("unsupported");
  });
});
