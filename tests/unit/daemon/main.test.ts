import { afterEach, describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { createConnection, createServer, type Server, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  defaultDeps,
  parseArgs,
  resolvePaths,
  run,
  startDaemon,
  type CliDeps,
  type Command,
  type Transport,
} from "../../../src/daemon/main.ts";
import type { Envelope } from "../../../src/protocol/envelope.ts";
import { PeerBusError } from "../../../src/protocol/errors.ts";
import { generateSecret } from "../../../src/daemon/auth.ts";
import { BlobStore } from "../../../src/daemon/blobs.ts";
import { Dedup } from "../../../src/daemon/dedup.ts";
import { Spool } from "../../../src/daemon/spool.ts";
import type { createOutbound as realCreateOutbound } from "../../../src/daemon/outbound.ts";
import { startServer as realStartServer } from "../../../src/daemon/server.ts";
import { deriveKey, parseSecret } from "../../../src/daemon/auth.ts";
import { decodeFrame, encodeFrame, FrameReader } from "../../../src/protocol/frame.ts";
import { IpcClient } from "../../../src/shared/ipc-client.ts";
import { Lifecycle } from "../../../src/daemon/lifecycle.ts";
import type { TransportHooks } from "../../../src/daemon/main.ts";
import { encodeIpcFrame, parseFrame, type DaemonFrame, type IpcFrame } from "../../../src/shared/ipc.ts";

const UNTIL_TIMEOUT_MS = 5_000;

const roots: string[] = [];
const stops: Array<() => Promise<void>> = [];
const servers: Server[] = [];

afterEach(async () => {
  for (const stop of stops.splice(0)) await stop();
  for (const server of servers.splice(0)) await new Promise<void>((resolve) => server.close(() => resolve()));
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

/** A scripted IPC peer for the CLI: it answers `hello` with `welcome` and every request with `answer`. */
async function fakeIpc(root: string, answer: (frame: IpcFrame) => DaemonFrame): Promise<{ path: string; token: string; received: IpcFrame[] }> {
  const path = join(root, `cli-${servers.length}.sock`);
  const token = "T".repeat(43);
  const received: IpcFrame[] = [];
  const server = createServer((socket: Socket) => {
    let buffered = "";
    socket.on("data", (chunk: Buffer) => {
      buffered += chunk.toString("utf8");
      for (let nl = buffered.indexOf("\n"); nl !== -1; nl = buffered.indexOf("\n")) {
        const line = buffered.slice(0, nl);
        buffered = buffered.slice(nl + 1);
        const frame = parseFrame(Buffer.from(line, "utf8"));
        received.push(frame);
        const reply: DaemonFrame = frame.t === "hello" ? { t: "welcome", self: "luxvtz", peers: [], mode: "loopback" } : answer(frame);
        // A scripted answer carries the request id so the client can match it.
        const id = "id" in frame ? frame.id : undefined;
        const withId: IpcFrame =
          (reply.t === "reply" || reply.t === "inbox.items" || reply.t === "error" || reply.t === "status") && id !== undefined
            ? { ...reply, id }
            : reply;
        socket.write(encodeIpcFrame(withId));
      }
    });
    socket.on("error", () => {});
  });
  servers.push(server);
  await new Promise<void>((resolve) => server.listen(path, () => resolve()));
  // The record of a daemon that is running, so `readReady()` hands it back: the pid has to exist.
  await writeFile(join(root, "run", "daemon.json"), JSON.stringify({ pid: process.pid, ipcPath: path, ipcToken: token, listen: "x", startedAt: 0 }));
  return { path, token, received };
}

/** One request on a raw socket: the frame goes out, the first frame back is the answer. */
function exchange(port: number, key: Buffer, env: Envelope): Promise<Envelope> {
  const socket = createConnection({ port, host: "127.0.0.2" });
  const reader = new FrameReader();
  return new Promise<Envelope>((resolve, reject) => {
    const deadline = setTimeout(() => {
      socket.destroy();
      reject(new Error("no answer from the daemon"));
    }, UNTIL_TIMEOUT_MS);
    socket.on("error", (err) => {
      clearTimeout(deadline);
      reject(err);
    });
    socket.on("data", (chunk: Buffer) => {
      for (const line of reader.feed(chunk)) {
        clearTimeout(deadline);
        socket.destroy();
        resolve(decodeFrame(line, key));
      }
    });
    socket.on("connect", () => socket.write(encodeFrame(env, key)));
  });
}

/** Yields to the event loop until the daemon has finished an asynchronous shutdown. */
async function eventually(predicate: () => Promise<boolean>, describe = "the daemon settled"): Promise<void> {
  const deadline = Date.now() + UNTIL_TIMEOUT_MS;
  while (!(await predicate())) {
    if (Date.now() > deadline) throw new Error(`until: condition not met after ${UNTIL_TIMEOUT_MS}ms — ${describe}`);
    await new Promise<void>((resolve) => setImmediate(resolve));
  }
}

/** The same bounded wait for a plain condition; no unbounded spin remains in this file. */
async function until(predicate: () => boolean, describe: string): Promise<void> {
  await eventually(async () => predicate(), describe);
}

async function exists(path: string): Promise<boolean> {
  return stat(path).then(
    () => true,
    () => false,
  );
}

async function tempRoot(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "peerbus-main-"));
  roots.push(root);
  return root;
}

const CONFIG = {
  self: { id: "luxvtz", listen: { mode: "loopback", port: 9737 } },
  peers: { rea: { host: "127.0.0.1", port: 9738, node: "rea", ask: "confirm" } },
  daemon: { script: null },
};

const STATUS_JSON = JSON.stringify({
  BackendState: "Running",
  Self: { DNSName: "luxvtz.tail1234.ts.net.", TailscaleIPs: ["100.64.0.5", "fd7a::1"] },
  Peer: {},
});
const WHOIS_JSON = JSON.stringify({ Node: { StableID: "nReaCNTRL", Name: "rea.tail1234.ts.net." } });

function deps(root: string, lines: string[], overrides: Partial<CliDeps> = {}): CliDeps {
  return {
    resolvePaths: () => ({ root, config: join(root, "config.json"), keys: join(root, "keys") }),
    nowMs: () => 1_700_000_000_000,
    log: () => {},
    platform: process.platform,
    username: "test",
    pid: process.pid,
    scheduler: { setTimeout: () => ({ cancel: () => {} }) },
    idleExitMs: 900_000,
    gcIntervalMs: 600_000,
    tailnetWaitMs: 30_000,
    out: (line) => lines.push(line),
    exec: async () => ({ code: 0, stdout: STATUS_JSON, stderr: "" }),
    ...overrides,
  };
}

function fakeTransport(sent: Envelope[] = []): Transport {
  return {
    outbox: {
      send: async (_peerId, env) => {
        sent.push(env);
        return "delivered";
      },
      ask: async () => ({ ok: true, text: "42" }),
    },
    listen: "127.0.0.1:9737",
    connections: () => 0,
    close: async () => {},
  };
}

describe("parseArgs", () => {
  test("every subcommand with its flags", () => {
    const cases: Array<[string[], Command]> = [
      [[], { name: "help" }],
      [["--help"], { name: "help" }],
      [["-h"], { name: "help" }],
      [["help"], { name: "help" }],
      [["serve"], { name: "serve" }],
      [["status"], { name: "status" }],
      [["pair"], { name: "pair" }],
      [["pair-add", "peerbus1:a:b:1:c"], { name: "pair-add", code: "peerbus1:a:b:1:c" }],
      [["send", "rea", "hi"], { name: "send", peer: "rea", text: "hi" }],
      [["send", "rea", "hi", "--agent", "main"], { name: "send", peer: "rea", text: "hi", agent: "main" }],
      [["send", "rea", "hi", "--file", "/tmp/a"], { name: "send", peer: "rea", text: "hi", file: "/tmp/a" }],
      [
        ["send", "rea", "hi", "--agent", "main", "--file", "/tmp/a"],
        { name: "send", peer: "rea", text: "hi", agent: "main", file: "/tmp/a" },
      ],
      [["ask", "rea", "why?"], { name: "ask", peer: "rea", question: "why?" }],
      [["ask", "rea", "why?", "--max-tokens", "128"], { name: "ask", peer: "rea", question: "why?", maxTokens: 128 }],
      [["inbox"], { name: "inbox" }],
      [["inbox", "--limit", "5"], { name: "inbox", limit: 5 }],
      [["stop"], { name: "stop" }],
    ];
    for (const [argv, expected] of cases) expect(parseArgs(argv)).toEqual(expected);
  });

  test("rejects unknown commands, unknown flags, wrong arity and bad numbers", () => {
    const cases = [
      ["nope"],
      ["serve", "extra"],
      ["status", "--json"],
      ["pair-add"],
      ["pair-add", "a", "b"],
      ["send", "rea"],
      ["send", "rea", "hi", "extra"],
      ["send", "rea", "hi", "--agent"],
      ["send", "rea", "hi", "--file"],
      ["ask", "rea", "why?", "--max-tokens"],
      ["ask", "rea", "why?", "--max-tokens", "0"],
      ["ask", "rea", "why?", "--max-tokens", "-1"],
      ["ask", "rea", "why?", "--max-tokens", "1.5"],
      ["ask", "rea", "why?", "--max-tokens", "abc"],
      ["ask", "rea", "why?", "--max-tokens", "99999999999999999999"],
      ["inbox", "--limit"],
      ["inbox", "--limit", "zero"],
      ["stop", "now"],
    ];
    for (const argv of cases) expect(() => parseArgs(argv)).toThrow(PeerBusError);
  });
});

describe("resolvePaths", () => {
  test("PEERBUS_HOME overrides the home directory", () => {
    const home = join("/home", "me", ".peerbus");
    expect(resolvePaths({}, "/home/me")).toEqual({ root: home, config: join(home, "config.json"), keys: join(home, "keys") });
    // The override is used verbatim; only the files below it are joined.
    expect(resolvePaths({ PEERBUS_HOME: "/data/pb" }, "/home/me")).toEqual({
      root: "/data/pb",
      config: join("/data/pb", "config.json"),
      keys: join("/data/pb", "keys"),
    });
  });
});

describe("defaultDeps", () => {
  test("wires the real process, clock, log and Tailscale binary", async () => {
    const d = defaultDeps("peerbus-no-such-tailscale");
    expect(d.resolvePaths().root).toBe(resolvePaths().root);
    expect(d.nowMs()).toBeGreaterThan(0);
    expect(d.platform).toBe(process.platform);
    expect(d.username.length).toBeGreaterThan(0);
    expect(d.pid).toBe(process.pid);
    expect(d.idleExitMs).toBe(900_000);
    d.out("line");
    d.log("info", "message");
    await expect(d.exec(["status", "--json"])).rejects.toMatchObject({ code: "unsupported" });

    // `serve` stays up until the daemon reports its own shutdown.
    const alive = d.keepAlive?.();
    await d.onShutdown?.();
    await alive;
  });
});

describe("run", () => {
  test("--help prints usage and exits 0", async () => {
    const lines: string[] = [];
    expect(await run(["--help"], deps("/unused", lines))).toBe(0);
    expect(lines).toHaveLength(1);
    expect(lines[0]).toContain("usage:");
    expect(lines[0]).toContain("peerbus pair-add <code>");
  });

  test("pair prints a pair code and bootstraps a config on first run", async () => {
    const root = await tempRoot();
    const lines: string[] = [];
    expect(await run(["pair"], deps(root, lines))).toBe(0);
    const printed = JSON.parse(lines[0]!) as { code: string };
    expect(printed.code).toMatch(/^peerbus1:luxvtz:100\.64\.0\.5:9737:[A-Za-z0-9_-]{43}$/);
    const saved = JSON.parse(await readFile(join(root, "config.json"), "utf8")) as { self: { id: string } };
    expect(saved.self.id).toBe("luxvtz");
  });

  test("pair without a usable tailnet name exits 2", async () => {
    const root = await tempRoot();
    const lines: string[] = [];
    const code = await run(
      ["pair"],
      deps(root, lines, { exec: async () => ({ code: 0, stdout: JSON.stringify({ BackendState: "NoState", Self: {} }), stderr: "" }) }),
    );
    expect(code).toBe(2);
    expect(JSON.parse(lines[0]!)).toMatchObject({ error: { code: "unsupported" } });
  });

  test("pair with a broken config exits 1", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "config.json"), "{");
    const lines: string[] = [];
    expect(await run(["pair"], deps(root, lines))).toBe(1);
    expect(JSON.parse(lines[0]!)).toMatchObject({ error: { code: "bad_envelope" } });
  });

  test("pair-add writes config and key with mode 0600 and rejects a malformed code", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "config.json"), JSON.stringify(CONFIG));
    const lines: string[] = [];
    const secret = "A".repeat(42) + "-";
    expect(await run(["pair-add", `peerbus1:rea:rea.tail1234.ts.net:9738:${secret}`], deps(root, lines))).toBe(0);
    expect(JSON.parse(lines[0]!)).toEqual({
      paired: "rea",
      code: `peerbus1:luxvtz:127.0.0.1:9737:${secret}`,
    });
    const saved = JSON.parse(await readFile(join(root, "config.json"), "utf8")) as { peers: Record<string, unknown> };
    expect(saved.peers["rea"]).toEqual({ host: "rea.tail1234.ts.net", port: 9738, node: "rea.tail1234.ts.net", ask: "confirm" });
    expect((await readFile(join(root, "keys", "rea.key"), "utf8")).trim()).toBe(secret);
    if (process.platform !== "win32") {
      expect((await stat(join(root, "keys", "rea.key"))).mode & 0o777).toBe(0o600);
      expect((await stat(join(root, "config.json"))).mode & 0o777).toBe(0o600);
    }

    const bad: string[] = [];
    expect(await run(["pair-add", "peerbus2:rea:host:1:secret"], deps(root, bad))).toBe(1);
    expect(JSON.parse(bad[0]!)).toMatchObject({ error: { code: "bad_envelope" } });

    const self: string[] = [];
    expect(await run(["pair-add", `peerbus1:luxvtz:host:1:${secret}`], deps(root, self))).toBe(1);
    expect(JSON.parse(self[0]!)).toMatchObject({ error: { code: "bad_frame" } });
  });

  /** A tailnet status whose self address is the node's own IPv4 and whose peer map is `peers`. */
  function tailnetStatus(peers: Record<string, unknown>): string {
    return JSON.stringify({
      BackendState: "Running",
      Self: { DNSName: "luxvtz.tailffe1ba.ts.net.", TailscaleIPs: ["100.108.53.10"] },
      Peer: peers,
    });
  }

  test("pair-add in tailnet mode stores the node name from the status map, not the IP", async () => {
    const root = await tempRoot();
    const tailnet = { ...CONFIG, self: { id: "luxvtz", listen: { mode: "tailnet", port: 9737 } } };
    await writeFile(join(root, "config.json"), JSON.stringify(tailnet));
    const calls: string[] = [];
    const secret = "A".repeat(42) + "-";
    const lines: string[] = [];
    const code = await run(
      ["pair-add", `peerbus1:desktop-96pljhh:100.108.53.30:9737:${secret}`],
      deps(root, lines, {
        exec: async (args) => {
          calls.push(args.join(" "));
          if (args[0] === "status") {
            return {
              code: 0,
              stdout: tailnetStatus({
                "nodekey:aaa": {
                  HostName: "desktop-96pljhh",
                  DNSName: "desktop-96pljhh.tailffe1ba.ts.net.",
                  TailscaleIPs: ["100.108.53.30", "fd7a::2"],
                  Online: true,
                },
              }),
              stderr: "",
            };
          }
          throw new Error(`unexpected ${args.join(" ")}`);
        },
      }),
    );
    expect(code).toBe(0);
    const saved = JSON.parse(await readFile(join(root, "config.json"), "utf8")) as { peers: Record<string, { host: string; port: number; node: string; ask: string }> };
    expect(saved.peers["desktop-96pljhh"]).toEqual({
      host: "100.108.53.30",
      port: 9737,
      node: "desktop-96pljhh.tailffe1ba.ts.net",
      ask: "confirm",
    });
    // The status map answered, so whois was never asked.
    expect(calls.filter((call) => call.startsWith("whois"))).toEqual([]);
    expect(calls.filter((call) => call.startsWith("status"))).toHaveLength(2);
  });

  test("pair-add falls back to whois, then to the host, without throwing", async () => {
    const root = await tempRoot();
    const tailnet = { ...CONFIG, self: { id: "luxvtz", listen: { mode: "tailnet", port: 9737 } } };
    await writeFile(join(root, "config.json"), JSON.stringify(tailnet));
    const secret = "A".repeat(42) + "-";

    // The status map has no entry for that IP: whois answers.
    const whoisCalls: string[] = [];
    const first = await run(
      ["pair-add", `peerbus1:peer-a:100.108.53.31:9737:${secret}`],
      deps(root, [], {
        exec: async (args) => {
          whoisCalls.push(args.join(" "));
          if (args[0] === "status") return { code: 0, stdout: tailnetStatus({}), stderr: "" };
          return { code: 0, stdout: JSON.stringify({ Node: { StableID: "n1", Name: "peer-a.tailffe1ba.ts.net." } }), stderr: "" };
        },
      }),
    );
    expect(first).toBe(0);
    expect(whoisCalls).toContain("whois --json 100.108.53.31");
    const saved = JSON.parse(await readFile(join(root, "config.json"), "utf8")) as { peers: Record<string, { node: string }> };
    expect(saved.peers["peer-a"]?.node).toBe("peer-a.tailffe1ba.ts.net");

    // Whois fails for that address: the host is stored, the daemon keeps going, and the reason is logged.
    const logs: string[] = [];
    const second = await run(
      ["pair-add", `peerbus1:peer-b:100.108.53.32:9737:${secret}`],
      deps(root, [], {
        log: (level, message) => logs.push(`${level}: ${message}`),
        exec: async (args) => {
          if (args[0] === "status") return { code: 0, stdout: tailnetStatus({}), stderr: "" };
          return { code: 1, stdout: "", stderr: "no such node" };
        },
      }),
    );
    expect(second).toBe(0);
    const after = JSON.parse(await readFile(join(root, "config.json"), "utf8")) as { peers: Record<string, { node: string }> };
    expect(after.peers["peer-b"]?.node).toBe("100.108.53.32");
    expect(logs).toContain("warn: pair-add: no tailnet node name for 100.108.53.32; storing the host");

    // The status call itself fails once: whois answers instead of the command giving up.
    let statusCalls = 0;
    const third = await run(
      ["pair-add", `peerbus1:peer-c:100.108.53.33:9737:${secret}`],
      deps(root, [], {
        exec: async (args) => {
          if (args[0] === "status") {
            statusCalls += 1;
            if (statusCalls === 1) return { code: 1, stdout: "", stderr: "not logged in" };
            return { code: 0, stdout: tailnetStatus({}), stderr: "" };
          }
          return { code: 0, stdout: JSON.stringify({ Node: { StableID: "n3", Name: "peer-c.tailffe1ba.ts.net." } }), stderr: "" };
        },
      }),
    );
    expect(third).toBe(0);
    const thirdConfig = JSON.parse(await readFile(join(root, "config.json"), "utf8")) as { peers: Record<string, { node: string }> };
    expect(thirdConfig.peers["peer-c"]?.node).toBe("peer-c.tailffe1ba.ts.net");
  });

  test("pair-add in loopback mode keeps the node equal to the host", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "config.json"), JSON.stringify(CONFIG));
    const calls: string[] = [];
    const secret = "A".repeat(42) + "-";
    expect(
      await run(
        ["pair-add", `peerbus1:rea:127.0.0.1:9738:${secret}`],
        deps(root, [], {
          exec: async (args) => {
            calls.push(args.join(" "));
            return { code: 0, stdout: STATUS_JSON, stderr: "" };
          },
        }),
      ),
    ).toBe(0);
    const saved = JSON.parse(await readFile(join(root, "config.json"), "utf8")) as { peers: Record<string, { node: string }> };
    expect(saved.peers["rea"]?.node).toBe("127.0.0.1");
    // Loopback verifies nothing, so no Tailscale call is made at all.
    expect(calls).toEqual([]);
  });

  test("a connection whose whois node matches the stored node is accepted, a different one is refused", async () => {
    // The real transport and the real server, with only the Tailscale CLI faked: what `pair-add`
    // stored must be exactly what the server's `whois` check compares against.
    const root = await tempRoot();
    const tailnet = { ...CONFIG, self: { id: "luxvtz", listen: { mode: "tailnet", port: 9737 } } };
    await writeFile(join(root, "config.json"), JSON.stringify(tailnet));
    const secret = generateSecret();
    let nodeName = "desktop-96pljhh.tailffe1ba.ts.net.";
    const exec: CliDeps["exec"] = async (args) => {
      if (args[0] === "wait") return { code: 0, stdout: "", stderr: "" };
      if (args[0] === "status") {
        return {
          code: 0,
          stdout: tailnetStatus({
            "nodekey:aaa": { HostName: "desktop-96pljhh", DNSName: "desktop-96pljhh.tailffe1ba.ts.net.", TailscaleIPs: ["100.108.53.30"], Online: true },
          }),
          stderr: "",
        };
      }
      if (args[0] === "whois") return { code: 0, stdout: JSON.stringify({ Node: { StableID: "n8MZx6seAC11CNTRL", Name: nodeName } }), stderr: "" };
      return { code: 1, stdout: "", stderr: "unexpected" };
    };
    const lines: string[] = [];
    expect(await run(["pair-add", `peerbus1:desktop-96pljhh:100.108.53.30:9737:${secret}`], deps(root, lines, { exec }))).toBe(0);
    const saved = JSON.parse(await readFile(join(root, "config.json"), "utf8")) as { peers: Record<string, { node: string }> };
    expect(saved.peers["desktop-96pljhh"]?.node).toBe("desktop-96pljhh.tailffe1ba.ts.net");

    // The real server, bound to a loopback alias because there is no tailnet here; everything
    // else — the config, the key file, the whois hook — is what `startDaemon` really wires.
    let listening: Awaited<ReturnType<typeof realStartServer>> | undefined;
    const d = deps(root, lines, {
      exec,
      startServer: (async (options: unknown) => {
        const real = options as Parameters<typeof realStartServer>[0];
        listening = await realStartServer({ ...real, config: { ...real.config, self: { ...real.config.self, listen: { mode: "tailnet", port: 0 } } }, address: "127.0.0.2" });
        return listening;
      }) as unknown as typeof realStartServer,
    });
    const handle = await startDaemon(d);
    stops.push(handle.stop);
    const port = listening?.port ?? 0;
    const key = deriveKey(parseSecret(secret), "luxvtz", "desktop-96pljhh", "frame-mac");
    const ask = (id: string): Envelope => ({ id, kind: "say", from: "desktop-96pljhh", to: "luxvtz", agent: "main", text: "hi", hop: 0 });

    await expect(exchange(port, key, ask("m1"))).resolves.toMatchObject({ kind: "ack", replyTo: "m1" });

    nodeName = "someone-else.tailffe1ba.ts.net.";
    await expect(exchange(port, key, ask("m2"))).resolves.toMatchObject({ kind: "error", error: { code: "peer_identity_mismatch" } });
  });

  test("status, inbox and stop drive the IPC client against a scripted server", async () => {
    const root = await tempRoot();
    await mkdir(join(root, "run"), { recursive: true });
    const fake = await fakeIpc(root, (frame): DaemonFrame => {
      if (frame.t === "status") {
        return { t: "status", self: "luxvtz", peers: ["rea"], mode: "loopback", listen: "100.64.0.5:9737", connections: 1, clients: 2, pid: 7, startedAt: 9 };
      }
      if (frame.t === "inbox") {
        return {
          t: "inbox.items",
          items: [{ envelope: { id: "m1", kind: "inbox", from: "rea", to: "luxvtz", hop: 0, text: "hi" } }],
          scanned: 4,
          truncated: true,
          skipped: [{ id: "m2", agent: "main" }],
        };
      }
      return { t: "reply", id: "ok", ok: true };
    });

    const lines: string[] = [];
    expect(await run(["status"], deps(root, lines))).toBe(0);
    expect(lines).toHaveLength(1);
    expect(JSON.parse(lines[0]!)).toMatchObject({ t: "status", listen: "100.64.0.5:9737", clients: 2 });

    lines.length = 0;
    expect(await run(["inbox", "--limit", "2"], deps(root, lines))).toBe(0);
    expect(JSON.parse(lines[0]!)).toMatchObject({ scanned: 4, truncated: true, skipped: [{ id: "m2", agent: "main" }] });

    lines.length = 0;
    expect(await run(["stop"], deps(root, lines))).toBe(0);
    expect(JSON.parse(lines[0]!)).toEqual({ ok: true, text: undefined, code: undefined });

    // The inbox reply is acknowledged, so the session does not see the same mail twice.
    const delivered = fake.received.find((frame) => frame.t === "delivered");
    expect(delivered).toEqual({ t: "delivered", ids: ["m1"] });
  });

  test("an error frame from the daemon exits 1 and is printed as an error", async () => {
    const root = await tempRoot();
    await mkdir(join(root, "run"), { recursive: true });
    await fakeIpc(root, () => ({ t: "error", code: "internal", message: "boom" }));
    const lines: string[] = [];
    expect(await run(["status"], deps(root, lines))).toBe(1);
    expect(JSON.parse(lines[0]!)).toEqual({ error: { code: "internal", message: "boom" } });
  });

  test("commands that need a running daemon exit 1 when there is none", async () => {
    const root = await tempRoot();
    for (const argv of [["status"], ["stop"], ["inbox"], ["send", "rea", "hi"], ["ask", "rea", "why?"]]) {
      const lines: string[] = [];
      expect(await run(argv, deps(root, lines))).toBe(1);
      expect(lines).toHaveLength(1);
      expect(JSON.parse(lines[0]!)).toMatchObject({ error: { code: "unsupported" } });
    }
  });

  test("a record left by a daemon that died is gone, so the commands report no daemon", async () => {
    const root = await tempRoot();
    await mkdir(join(root, "run"), { recursive: true });
    const readyPath = join(root, "run", "daemon.json");
    await writeFile(readyPath, JSON.stringify({ pid: 2_147_483_646, ipcPath: join(root, "run", "ipc.sock"), ipcToken: "t", listen: "x", startedAt: 0 }));
    const lines: string[] = [];
    expect(await run(["status"], deps(root, lines))).toBe(1);
    expect(JSON.parse(lines[0]!)).toMatchObject({ error: { code: "unsupported" } });
    // The stale record is gone, so the next `serve` starts from a clean root.
    await expect(stat(readyPath)).rejects.toThrow();
    await new Lifecycle(root, deps(root, lines).nowMs).acquire();
  });

  test("serve without a config exits 2", async () => {
    const root = await tempRoot();
    const lines: string[] = [];
    expect(await run(["serve"], deps(root, lines))).toBe(2);
    expect(JSON.parse(lines[0]!)).toMatchObject({ error: { code: "unsupported" } });
  });

  test("a transport that fails to open releases the lock", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "config.json"), JSON.stringify(CONFIG));
    const lines: string[] = [];
    const d = deps(root, lines, { openTransport: async () => Promise.reject(new PeerBusError("unsupported", "tailscale not found")) });
    expect(await run(["serve"], d)).toBe(2);
    await expect(stat(join(root, "run", "daemon.lock"))).rejects.toThrow();
  });
});

describe("the real transport wiring", () => {
  test("openRealTransport adapts the transport slice to the Outbox contract", async () => {
    const outboundOptions: Array<Record<string, unknown>> = [];
    const serverOptions: Array<Record<string, unknown>> = [];
    let outcome: { outcome: "delivered" } | { outcome: "rejected"; code: "spool_full" } = { outcome: "delivered" };
    let closed = 0;
    // Injected through `deps`, never through `mock.module`: a module mock would leak into every later test file.
    const createOutbound = ((options: Record<string, unknown>) => {
      outboundOptions.push(options);
      return {
        send: async () => outcome,
        ask: async () => ({ ok: true, text: "42" }),
        fetchBlob: async () => {},
        sent: () => undefined,
        close: async () => {
          closed += 1;
        },
      };
    }) as unknown as typeof realCreateOutbound;
    const startServer = (async (options: Record<string, unknown>) => {
      serverOptions.push(options);
      return { address: "127.0.0.1", port: 9737, connections: () => 3, close: async () => void (closed += 1) };
    }) as unknown as typeof realStartServer;

    const root = await tempRoot();
    // `other` has no key file, so it must be left out of the secret map.
    const config = { ...CONFIG, peers: { ...CONFIG.peers, other: { host: "127.0.0.1", port: 9739, node: "other", ask: "deny" } } };
    await writeFile(join(root, "config.json"), JSON.stringify(config));
    await mkdir(join(root, "keys"), { recursive: true });
    const secret = generateSecret();
    await writeFile(join(root, "keys", "rea.key"), `${secret}\n`);
    const logs: string[] = [];
    const d = deps(root, [], { log: (level, message) => logs.push(`${level}: ${message}`), createOutbound, startServer });
    const handle = await startDaemon(d);

    // The pair secret of a configured peer is parsed; a peer without a key file is left out.
    const secrets = outboundOptions[0]?.["secrets"] as Map<string, Buffer>;
    expect([...secrets.keys()]).toEqual(["rea"]);
    expect(secrets.get("rea")?.byteLength).toBe(32);
    await (outboundOptions[0]?.["sleep"] as (ms: number) => Promise<void>)(0);

    const ready = JSON.parse(await readFile(join(root, "run", "daemon.json"), "utf8")) as { ipcPath: string; ipcToken: string; listen: string };
    expect(ready.listen).toBe("127.0.0.1:9737");

    // No session yet: an ask is denied without asking anyone.
    const onAsk = serverOptions[0]?.["onAsk"] as (env: Envelope, reply: (env: Envelope) => Promise<void>) => Promise<void>;
    const replies: Envelope[] = [];
    const askEnv: Envelope = { id: "q0", kind: "ask", from: "rea", to: "luxvtz", hop: 0, text: "why?", ask: { maxTokens: 8, maxContextBytes: 1, timeoutMs: 1_000 } };
    await onAsk(askEnv, async (env) => void replies.push(env));
    expect(replies[0]).toMatchObject({ kind: "ask.deny", replyTo: "q0", error: { code: "no_session" } });

    const client = new IpcClient(ready.ipcPath, ready.ipcToken, { agent: "main", kind: "main", sessionId: "s1", pid: 7 });
    const pushed: DaemonFrame[] = [];
    client.onFrame((frame) => {
      pushed.push(frame);
      if (frame.t === "ask.in") {
        client.send({ t: "consent", id: frame.id, allow: true });
        client.send({ t: "reply", id: frame.id, ok: true, text: "42" });
      }
    });
    await client.connect();

    // With a session the same ask goes through consent and the side turn.
    await onAsk({ ...askEnv, id: "q1" }, async (env) => void replies.push(env));
    expect(replies[1]).toMatchObject({ kind: "ask.reply", replyTo: "q1", ok: true, text: "42" });

    // say and ask from the session reach the transport, and a rejection is logged.
    expect(await client.request({ t: "say", id: "s1", to: "rea", text: "hi" }, 2_000)).toMatchObject({ t: "reply", id: "s1", ok: true, outcome: "delivered" });
    outcome = { outcome: "rejected", code: "spool_full" };
    expect(await client.request({ t: "say", id: "s2", to: "rea", text: "hi" }, 2_000)).toMatchObject({ t: "reply", id: "s2", ok: false, outcome: "rejected" });
    expect(await client.request({ t: "ask", id: "s3", to: "rea", text: "why?" }, 2_000)).toMatchObject({ t: "reply", id: "s3", ok: true, text: "42" });
    expect(logs).toContain("warn: send to rea rejected: spool_full");
    expect(await client.request({ t: "status", id: "s4" }, 2_000)).toMatchObject({ t: "status", connections: 3, listen: "127.0.0.1:9737" });

    // A freshly spooled envelope is pushed; one whose blob digest is unusable is logged, not thrown.
    const fetchBlob = serverOptions[0]?.["fetchBlob"] as (peerId: string, envelopeId: string, blob: { sha256: string; size: number; name: string }) => Promise<void>;
    const sent = serverOptions[0]?.["sent"] as (id: string) => Envelope | undefined;
    await fetchBlob("rea", "e1", { sha256: "c".repeat(64), size: 1, name: "n" });
    expect(sent("e1")).toBeUndefined();

    const onStored = serverOptions[0]?.["onStored"] as (env: Envelope) => void;
    onStored({ id: "m1", kind: "say", from: "rea", to: "luxvtz", agent: "main", hop: 0, text: "hi" });
    onStored({ id: "m2", kind: "say", from: "rea", to: "luxvtz", agent: "main", hop: 0, text: "hi", blob: { sha256: "not-a-digest", size: 1, name: "n" } });
    await eventually(async () => pushed.some((frame) => frame.t === "mail" && frame.envelope.id === "m1"));
    await eventually(async () => logs.some((line) => line.startsWith("error: deliver failed:")));

    client.close();
    await handle.stop();
    expect(closed).toBe(2);
    stops.push(handle.stop);
  });
});

describe("the spool seam", () => {
  test("createSpool is used instead of the default and that one instance reaches the server and the IPC deps", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "config.json"), JSON.stringify(CONFIG));
    const calls: Array<{ root: string; dedup: Dedup }> = [];
    const spool = new Spool(root, new Dedup(root));
    const serverOptions: Array<Record<string, unknown>> = [];
    const d = deps(root, [], {
      createSpool: (spoolRoot, dedup) => {
        calls.push({ root: spoolRoot, dedup });
        return spool;
      },
      startServer: (async (options: Record<string, unknown>) => {
        serverOptions.push(options);
        return { address: "127.0.0.1", port: 9737, connections: () => 0, close: async () => {} };
      }) as unknown as typeof realStartServer,
      createOutbound: (() => ({
        send: async () => ({ outcome: "delivered" }),
        ask: async () => ({ ok: true, text: "42" }),
        fetchBlob: async () => {},
        sent: () => undefined,
        close: async () => {},
      })) as unknown as typeof realCreateOutbound,
    });
    const handle = await startDaemon(d);
    stops.push(handle.stop);

    // The factory ran once, with the daemon root and a dedup that indexes that root.
    expect(calls).toHaveLength(1);
    expect(calls[0]?.root).toBe(root);
    expect(calls[0]?.dedup).toBeInstanceOf(Dedup);

    // The very same object is what the transport works on.
    expect(serverOptions[0]?.["spool"]).toBe(spool);

    // So is the IPC mailbox: an envelope read back through a session comes from the injected spool.
    const ready = JSON.parse(await readFile(join(root, "run", "daemon.json"), "utf8")) as { ipcPath: string; ipcToken: string };
    await spool.append({ id: "m1", kind: "inbox", from: "rea", to: "luxvtz", hop: 0, text: "hi" }, 1_700_000_000_000);
    const client = new IpcClient(ready.ipcPath, ready.ipcToken, { agent: "main", kind: "main", sessionId: "s1", pid: 7 });
    await client.connect();
    const answer = await client.request({ t: "inbox", limit: 5 }, 2_000);
    expect(answer).toMatchObject({ t: "inbox.items", scanned: 1 });
    expect((answer as Extract<IpcFrame, { t: "inbox.items" }>).items.map((item) => item.envelope.id)).toEqual(["m1"]);
    client.close();
  });

  test("without the seam the daemon builds its own spool", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "config.json"), JSON.stringify(CONFIG));
    const serverOptions: Array<Record<string, unknown>> = [];
    const d = deps(root, [], {
      startServer: (async (options: Record<string, unknown>) => {
        serverOptions.push(options);
        return { address: "127.0.0.1", port: 9737, connections: () => 0, close: async () => {} };
      }) as unknown as typeof realStartServer,
      createOutbound: (() => ({
        send: async () => ({ outcome: "delivered" }),
        ask: async () => ({ ok: true, text: "42" }),
        fetchBlob: async () => {},
        sent: () => undefined,
        close: async () => {},
      })) as unknown as typeof realCreateOutbound,
    });
    const handle = await startDaemon(d);
    stops.push(handle.stop);
    expect(serverOptions[0]?.["spool"]).toBeInstanceOf(Spool);
  });
});

describe("blob housekeeping", () => {
  /** A store whose quota holds two 400-byte blobs, so a third puts it over. */
  function smallStore(root: string): BlobStore {
    return new BlobStore(root, { quotaTotal: 1_000, quotaPerPeer: 8_000 });
  }

  async function storeBlob(blobs: BlobStore, root: string, body: string): Promise<{ sha256: string; size: number }> {
    const file = join(root, `${body}.bin`);
    await writeFile(file, body.repeat(400));
    return blobs.putFile(file);
  }

  test("the scheduled gc evicts the least recently used unpinned blob and logs the count", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "config.json"), JSON.stringify(CONFIG));
    const logs: string[] = [];
    const timers: Array<{ fn: () => void; ms: number; live: boolean }> = [];
    let blobs!: BlobStore;
    const d = deps(root, [], {
      log: (level, message) => logs.push(`${level}: ${message}`),
      scheduler: {
        setTimeout: (fn, ms) => {
          const job = { fn, ms, live: true };
          timers.push(job);
          return {
            cancel: () => {
              job.live = false;
            },
          };
        },
      },
      createBlobStore: (storeRoot) => {
        blobs = smallStore(storeRoot);
        return blobs;
      },
      openTransport: async () => fakeTransport(),
    });
    const handle = await startDaemon(d);
    stops.push(handle.stop);

    // The startup pass ran through the injected scheduler's sibling: no timer has fired yet.
    expect(logs.filter((line) => line.includes("blob gc"))).toHaveLength(0);
    const tick = timers.find((job) => job.ms === 600_000);
    expect(tick).toBeDefined();

    const first = await storeBlob(blobs, root, "a");
    const second = await storeBlob(blobs, root, "b");
    const third = await storeBlob(blobs, root, "c");
    blobs.pin(third.sha256, "undelivered-envelope");

    // One tick of the injected scheduler: the oldest unpinned blob goes, the pinned one stays.
    tick?.fn();
    await eventually(async () => logs.some((line) => line.includes("blob gc removed")));
    expect(logs).toContain("info: blob gc removed 1 blob(s)");
    expect(await blobs.has(first.sha256)).toBe(false);
    expect(await blobs.has(second.sha256)).toBe(true);
    expect(await blobs.has(third.sha256)).toBe(true);

    // The tick re-armed itself through the same scheduler, and no digest or name reached the log.
    await eventually(async () => timers.filter((job) => job.ms === 600_000 && job.live).length === 2);
    expect(logs.join("\n")).not.toContain(first.sha256);
    expect(logs.join("\n")).not.toContain("a.bin");

    // A store that throws does not take the daemon down; the code is logged.
    const failing = await tempRoot();
    await writeFile(join(failing, "config.json"), JSON.stringify(CONFIG));
    const failureLogs: string[] = [];
    const failingDeps = deps(failing, [], {
      log: (level, message) => failureLogs.push(`${level}: ${message}`),
      createBlobStore: (storeRoot) =>
        Object.assign(new BlobStore(storeRoot), {
          gc: () => Promise.reject(new PeerBusError("internal", "disk on fire")),
        }),
      openTransport: async () => fakeTransport(),
    });
    const failingHandle = await startDaemon(failingDeps);
    stops.push(failingHandle.stop);
    expect(failureLogs).toContain("warn: blob gc failed: internal");
  });

  test("a blob fetch that cannot fit the free space is refused before any byte is requested", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "config.json"), JSON.stringify(CONFIG));
    const logs: string[] = [];
    const serverOptions: Array<Record<string, unknown>> = [];
    let fetched = 0;
    const blobs = new BlobStore(root);
    // A disk with 1 KiB free: the 64 KiB blob cannot be received.
    Object.defineProperty(blobs, "freeSpace", { value: () => Promise.resolve(1_024) });
    const d = deps(root, [], {
      log: (level, message) => logs.push(`${level}: ${message}`),
      createBlobStore: () => blobs,
      createOutbound: (() => ({
        send: async () => ({ outcome: "delivered" }),
        ask: async () => ({ ok: true, text: "42" }),
        fetchBlob: async () => {
          fetched += 1;
        },
        sent: () => undefined,
        close: async () => {},
      })) as unknown as typeof realCreateOutbound,
      startServer: (async (options: Record<string, unknown>) => {
        serverOptions.push(options);
        return { address: "127.0.0.1", port: 9737, connections: () => 0, close: async () => {} };
      }) as unknown as typeof realStartServer,
    });
    const handle = await startDaemon(d);
    stops.push(handle.stop);

    const fetchBlob = serverOptions[0]?.["fetchBlob"] as (peerId: string, id: string, blob: { sha256: string; size: number; name: string }) => Promise<void>;
    const tooBig = { sha256: "c".repeat(64), size: 65_536, name: "big.bin" };
    await expect(fetchBlob("rea", "e1", tooBig)).rejects.toMatchObject({ code: "blob_quota" });
    expect(fetched).toBe(0);
    expect(logs).toContain("warn: rea: blob fetch refused: blob_quota");

    // A blob that does fit goes through to the outbound queue unchanged.
    await fetchBlob("rea", "e2", { sha256: "d".repeat(64), size: 512, name: "small.bin" });
    expect(fetched).toBe(1);
  });
});

describe("the bind address", () => {
  /** Records the Tailscale calls and answers them with a running tailnet. */
  function tailnetExec(calls: string[]): CliDeps["exec"] {
    return async (args) => {
      calls.push(args.join(" "));
      if (args[0] === "status") return { code: 0, stdout: STATUS_JSON, stderr: "" };
      if (args[0] === "whois") return { code: 0, stdout: WHOIS_JSON, stderr: "" };
      return { code: 0, stdout: "", stderr: "" };
    };
  }

  async function wiring(root: string, config: unknown, exec: CliDeps["exec"]): Promise<{ serverOptions: Array<Record<string, unknown>>; lines: string[]; code: number }> {
    await writeFile(join(root, "config.json"), JSON.stringify(config));
    const serverOptions: Array<Record<string, unknown>> = [];
    const lines: string[] = [];
    const d = deps(root, lines, {
      exec,
      createOutbound: (() => ({
        send: async () => ({ outcome: "delivered" }),
        ask: async () => ({ ok: true, text: "42" }),
        fetchBlob: async () => {},
        sent: () => undefined,
        close: async () => {},
      })) as unknown as typeof realCreateOutbound,
      startServer: (async (options: Record<string, unknown>) => {
        serverOptions.push(options);
        return { address: String(options["address"]), port: 9737, connections: () => 0, close: async () => {} };
      }) as unknown as typeof realStartServer,
    });
    try {
      const handle = await startDaemon(d);
      stops.push(handle.stop);
      return { serverOptions, lines, code: 0 };
    } catch {
      // No tailnet: the daemon refuses to start and must not have opened anything.
      return { serverOptions, lines, code: 2 };
    }
  }

  test("loopback binds 127.0.0.1 and never calls Tailscale", async () => {
    const root = await tempRoot();
    const calls: string[] = [];
    const { serverOptions, code } = await wiring(root, CONFIG, tailnetExec(calls));
    expect(code).toBe(0);
    expect(serverOptions[0]?.["address"]).toBe("127.0.0.1");
    expect(serverOptions[0]?.["whois"]).toBeUndefined();
    expect(calls).toEqual([]);
  });

  test("tailnet passes the node's own IPv4 and a whois backed by the CLI", async () => {
    const root = await tempRoot();
    const calls: string[] = [];
    const tailnet = { ...CONFIG, self: { id: "luxvtz", listen: { mode: "tailnet", port: 9737 } } };
    const { serverOptions, code } = await wiring(root, tailnet, tailnetExec(calls));
    expect(code).toBe(0);
    expect(serverOptions[0]?.["address"]).toBe("100.64.0.5");
    expect(calls).toEqual(["wait --timeout=30s", "status --json"]);

    const whoisFn = serverOptions[0]?.["whois"] as (ip: string) => Promise<{ node: string; stableId: string }>;
    await expect(whoisFn("100.101.102.104")).resolves.toEqual({ node: "rea.tail1234.ts.net", stableId: "nReaCNTRL" });
    expect(calls.at(-1)).toBe("whois --json 100.101.102.104");
  });

  test("serve in tailnet mode without a tailnet exits 2 and opens no socket", async () => {
    const root = await tempRoot();
    const tailnet = { ...CONFIG, self: { id: "luxvtz", listen: { mode: "tailnet", port: 9737 } } };
    await writeFile(join(root, "config.json"), JSON.stringify(tailnet));
    const serverOptions: Array<Record<string, unknown>> = [];
    const lines: string[] = [];
    const code = await run(["serve"], deps(root, lines, {
      exec: async (args) => ({
        code: 0,
        stdout: args[0] === "status" ? JSON.stringify({ BackendState: "NoState", Self: { TailscaleIPs: null } }) : "",
        stderr: "",
      }),
      createOutbound: (() => ({
        send: async () => ({ outcome: "delivered" }),
        ask: async () => ({ ok: true, text: "42" }),
        fetchBlob: async () => {},
        sent: () => undefined,
        close: async () => {},
      })) as unknown as typeof realCreateOutbound,
      startServer: (async (options: Record<string, unknown>) => {
        serverOptions.push(options);
        return { address: "x", port: 1, connections: () => 0, close: async () => {} };
      }) as unknown as typeof realStartServer,
    }));
    expect(code).toBe(2);
    expect(serverOptions).toHaveLength(0);
    expect(JSON.parse(lines[0]!)).toMatchObject({ error: { code: "unsupported" } });
    // The lock is released, so the next attempt is not blocked by a daemon that never started.
    await expect(stat(join(root, "run", "daemon.lock"))).rejects.toThrow();
  });

  test("a tailnet that is down or has no IPv4 opens no socket", async () => {
    const noState = await tempRoot();
    const down: string[] = [];
    const first = await wiring(noState, { ...CONFIG, self: { id: "luxvtz", listen: { mode: "tailnet", port: 9737 } } }, async (args) => {
      down.push(args.join(" "));
      if (args[0] === "status") return { code: 0, stdout: JSON.stringify({ BackendState: "NoState", Self: { TailscaleIPs: null } }), stderr: "" };
      return { code: 0, stdout: "", stderr: "" };
    });
    expect(first.code).toBe(2);
    expect(first.serverOptions).toHaveLength(0);
    expect(down).toEqual(["wait --timeout=30s", "status --json"]);

    const noIp = await tempRoot();
    const second = await wiring(noIp, { ...CONFIG, self: { id: "luxvtz", listen: { mode: "tailnet", port: 9737 } } }, async (args) => ({
      code: 0,
      stdout: args[0] === "status" ? JSON.stringify({ BackendState: "Running", Self: { TailscaleIPs: ["fd7a::1"] } }) : "",
      stderr: "",
    }));
    expect(second.code).toBe(2);
    expect(second.serverOptions).toHaveLength(0);

    // `tailscale wait` itself failing means no tailnet either.
    const notUp = await tempRoot();
    const third = await wiring(notUp, { ...CONFIG, self: { id: "luxvtz", listen: { mode: "tailnet", port: 9737 } } }, async () => ({
      code: 1,
      stdout: "",
      stderr: "not running",
    }));
    expect(third.code).toBe(2);
    expect(third.serverOptions).toHaveLength(0);

    // And the CLI missing entirely is `unsupported`, not a crash.
    const missing = await tempRoot();
    const fourth = await wiring(missing, { ...CONFIG, self: { id: "luxvtz", listen: { mode: "tailnet", port: 9737 } } }, async () => {
      throw new PeerBusError("unsupported", "tailscale not found");
    });
    expect(fourth.code).toBe(2);
    expect(fourth.serverOptions).toHaveLength(0);
  });
});

describe("startDaemon and the IPC commands", () => {
  async function boot(root: string, lines: string[], overrides: Partial<CliDeps> = {}): Promise<{ d: CliDeps; sent: Envelope[] }> {
    await writeFile(join(root, "config.json"), JSON.stringify(CONFIG));
    const sent: Envelope[] = [];
    const d = deps(root, lines, { openTransport: async () => fakeTransport(sent), ...overrides });
    const handle = await startDaemon(d);
    stops.push(handle.stop);
    return { d, sent };
  }

  test("serve prints one JSON line and the CLI commands drive the IPC client", async () => {
    const root = await tempRoot();
    const lines: string[] = [];
    const { d, sent } = await boot(root, lines);
    const daemonJson = JSON.parse(await readFile(join(root, "run", "daemon.json"), "utf8")) as { ipcToken: string; ipcPath: string; pid: number; listen: string };
    expect(daemonJson).toMatchObject({ ipcToken: expect.stringMatching(/^[A-Za-z0-9_-]{43}$/), pid: process.pid, listen: "127.0.0.1:9737" });

    const serveLines: string[] = [];
    expect(await run(["serve"], { ...d, out: (line) => serveLines.push(line) })).toBe(2); // the lock is held
    expect(JSON.parse(serveLines[0]!)).toMatchObject({ error: { code: "unsupported" } });

    lines.length = 0;
    expect(await run(["status"], d)).toBe(0);
    expect(JSON.parse(lines[0]!)).toMatchObject({ t: "status", self: "luxvtz", peers: ["rea"], mode: "loopback", listen: "127.0.0.1:9737", pid: process.pid });

    lines.length = 0;
    expect(await run(["send", "rea", "ping", "--agent", "main"], d)).toBe(0);
    expect(JSON.parse(lines[0]!)).toEqual({ outcome: "delivered", kind: "say" });
    expect(sent[0]).toMatchObject({ kind: "say", from: "luxvtz", to: "rea", agent: "main", text: "ping" });

    // Without `--agent` the documented step works and the envelope is an inbox: delivered, no wake.
    lines.length = 0;
    expect(await run(["send", "rea", "ping"], d)).toBe(0);
    expect(JSON.parse(lines[0]!)).toEqual({ outcome: "delivered", kind: "inbox" });
    expect(sent[1]).toEqual({ id: expect.any(String), kind: "inbox", from: "luxvtz", to: "rea", hop: 0, text: "ping" });
    expect(sent[1]?.agent).toBeUndefined();

    lines.length = 0;
    expect(await run(["ask", "rea", "why?", "--max-tokens", "64"], d)).toBe(0);
    expect(JSON.parse(lines[0]!)).toEqual({ ok: true, text: "42", code: undefined });

    // A file argument is staged in the blob store and attached to the envelope.
    const attachment = join(root, "note.txt");
    await writeFile(attachment, "attached");
    lines.length = 0;
    expect(await run(["send", "rea", "see this", "--file", attachment], d)).toBe(0);
    expect(sent[2]?.blob).toMatchObject({ name: "note.txt", size: 8 });

    lines.length = 0;
    expect(await run(["inbox", "--limit", "3"], d)).toBe(0);
    expect(JSON.parse(lines[0]!)).toEqual({ items: [], scanned: 0, truncated: false, skipped: [], addressed: [] });

    lines.length = 0;
    expect(await run(["stop"], d)).toBe(0);
    expect(JSON.parse(lines[0]!)).toEqual({ ok: true, text: undefined, code: undefined });
  });

  test("an unknown command and a missing peer are refused", async () => {
    const root = await tempRoot();
    const lines: string[] = [];
    expect(await run(["frobnicate"], deps(root, lines))).toBe(1);
    expect(JSON.parse(lines[0]!)).toMatchObject({ error: { code: "bad_frame" } });

    const { d } = await boot(root, lines, {
      openTransport: async () => ({
        ...fakeTransport(),
        outbox: {
          send: async () => {
            throw new PeerBusError("unknown_peer", "no such peer");
          },
          ask: async () => ({ ok: false as const, code: "unknown_peer" as const }),
        },
      }),
    });
    lines.length = 0;
    expect(await run(["send", "ghost", "hi"], d)).toBe(1);
    expect(JSON.parse(lines[0]!)).toEqual({ ok: false, text: undefined, code: "unknown_peer", kind: "inbox" });
  });

  test("a rejected send and a denied ask exit 1", async () => {
    const root = await tempRoot();
    const lines: string[] = [];
    const { d } = await boot(root, lines, {
      openTransport: async () => ({
        ...fakeTransport(),
        outbox: { send: async () => "rejected" as const, ask: async () => ({ ok: false as const, code: "consent_denied" as const }) },
      }),
    });
    lines.length = 0;
    expect(await run(["send", "rea", "ping"], d)).toBe(1);
    expect(JSON.parse(lines[0]!)).toEqual({ outcome: "rejected", kind: "inbox" });
    lines.length = 0;
    expect(await run(["ask", "rea", "why?"], d)).toBe(1);
    expect(JSON.parse(lines[0]!)).toEqual({ ok: false, text: undefined, code: "consent_denied" });
  });

  test("mail spooled by the transport reaches the routed session, and inbox marks it delivered", async () => {
    const root = await tempRoot();
    const lines: string[] = [];
    let deliver: ((env: Envelope) => Promise<boolean>) | undefined;
    const { d } = await boot(root, lines, {
      openTransport: async (hooks) => {
        deliver = hooks.deliver;
        return fakeTransport();
      },
    });
    const ready = JSON.parse(await readFile(join(root, "run", "daemon.json"), "utf8")) as { ipcPath: string; ipcToken: string };
    const client = new IpcClient(ready.ipcPath, ready.ipcToken, { agent: "main", kind: "main", sessionId: "s1", pid: 7 });
    const pushed: DaemonFrame[] = [];
    client.onFrame((frame) => pushed.push(frame));
    await client.connect();

    const env: Envelope = { id: "m1", kind: "say", from: "rea", to: "luxvtz", agent: "main", hop: 0, text: "hi" };
    expect(await deliver?.(env)).toBe(true);
    await until(() => pushed.length > 0, "the envelope was pushed to the session");
    expect(pushed[0]).toMatchObject({ t: "mail", envelope: { id: "m1" } });

    lines.length = 0;
    expect(await run(["inbox"], d)).toBe(0);
    expect(JSON.parse(lines[0]!)).toMatchObject({ scanned: 0 });
    client.close();
  });

  test("consent and reply frames from a session reach the gate, and a stale id is logged", async () => {
    const root = await tempRoot();
    const lines: string[] = [];
    const logs: string[] = [];
    const { d } = await boot(root, lines, { log: (level, message) => logs.push(`${level}: ${message}`) });
    const ready = JSON.parse(await readFile(join(root, "run", "daemon.json"), "utf8")) as { ipcPath: string; ipcToken: string };
    const client = new IpcClient(ready.ipcPath, ready.ipcToken, { agent: "main", kind: "main", sessionId: "s1", pid: 7 });
    await client.connect();
    client.send({ t: "consent", id: "gone", allow: true });
    client.send({ t: "reply", id: "gone", ok: true, text: "x" });
    client.send({ t: "reply", id: "gone", ok: false });
    await until(() => logs.length >= 3, "the daemon logged both refused frames");
    expect(logs).toContain("warn: consent answer refused for gone");
    expect(logs).toContain("warn: reply refused for gone");
    client.close();
    expect(d.pid).toBe(process.pid);
  });

  test("the idle exit fires once nothing is connected and re-arms while a session is", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "config.json"), JSON.stringify(CONFIG));
    const timers: Array<{ fn: () => void; ms: number; live: boolean }> = [];
    const d = deps(root, [], {
      scheduler: {
        setTimeout: (fn, ms) => {
          const job = { fn, ms, live: true };
          timers.push(job);
          return {
            cancel: () => {
              job.live = false;
            },
          };
        },
      },
      openTransport: async () => fakeTransport(),
    });
    const handle = await startDaemon(d);
    stops.push(handle.stop);
    const ready = JSON.parse(await readFile(join(root, "run", "daemon.json"), "utf8")) as { ipcPath: string; ipcToken: string };
    const client = new IpcClient(ready.ipcPath, ready.ipcToken, { agent: "main", kind: "main", sessionId: "s1", pid: 7 });
    await client.connect();

    // Two timers are armed: the idle countdown and the blob gc tick, both through the injected scheduler.
    const idleJob = timers.find((job) => job.ms === 900_000);
    const gcJob = timers.find((job) => job.ms === 600_000);
    expect(idleJob).toBeDefined();
    expect(gcJob).toBeDefined();

    idleJob?.fn(); // busy: a session is connected, so the countdown starts over
    expect(timers.filter((job) => job.ms === 900_000 && job.live)).toHaveLength(2);
    await expect(stat(join(root, "run", "daemon.lock"))).resolves.toBeDefined();

    client.close();
    await eventually(async () => handle.ipc.clients === 0);
    const rearmed = timers.filter((job) => job.ms === 900_000).at(-1);
    rearmed?.fn(); // idle: the daemon stops itself
    await eventually(async () => !(await exists(join(root, "run", "daemon.lock"))));
    expect(timers.filter((job) => job.ms === 600_000 && job.live)).toHaveLength(0);
  });

  test("a second daemon on the same root is refused", async () => {
    const root = await tempRoot();
    const lines: string[] = [];
    const { d } = await boot(root, lines);
    await expect(startDaemon(d)).rejects.toMatchObject({ code: "unsupported" });
  });

  test("a refused IPC token and a timeout exit 1", async () => {
    const root = await tempRoot();
    const lines: string[] = [];
    const { d } = await boot(root, lines);
    const readyPath = join(root, "run", "daemon.json");
    const ready = JSON.parse(await readFile(readyPath, "utf8")) as { ipcToken: string };
    await writeFile(readyPath, JSON.stringify({ ...ready, ipcToken: `${ready.ipcToken}x` }));
    expect(await run(["status"], d)).toBe(1);
    expect(JSON.parse(lines[0]!)).toMatchObject({ error: { code: "peer_identity_mismatch" } });
  });

  test("serve prints one JSON line and stop releases the lock", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "config.json"), JSON.stringify(CONFIG));
    const lines: string[] = [];
    const d = deps(root, lines, { openTransport: async () => fakeTransport() });
    let stopped = false;
    expect(await run(["serve"], { ...d, onShutdown: () => void (stopped = true) })).toBe(0);
    expect(lines).toHaveLength(1);
    const ready = JSON.parse(lines[0]!) as { listening: string; ipc: string; pid: number };
    expect(ready).toEqual({ listening: "127.0.0.1:9737", ipc: expect.any(String), pid: process.pid });

    lines.length = 0;
    expect(await run(["stop"], d)).toBe(0);
    await until(() => stopped, "the daemon reported its shutdown");
    await expect(stat(join(root, "run", "daemon.lock"))).rejects.toThrow();
  });

  test("stop is idempotent and releases the lock", async () => {
    const root = await tempRoot();
    const lines: string[] = [];
    const d = deps(root, lines, { openTransport: async () => fakeTransport() });
    await writeFile(join(root, "config.json"), JSON.stringify(CONFIG));
    const handle = await startDaemon(d);
    await handle.stop();
    await handle.stop();
    await expect(stat(join(root, "run", "daemon.lock"))).rejects.toThrow();
    await expect(stat(join(root, "run", "daemon.json"))).rejects.toThrow();
  });
});
