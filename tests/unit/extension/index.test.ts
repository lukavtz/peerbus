import { afterEach, describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ExtensionContext } from "@oh-my-pi/pi-coding-agent";
import type { Config } from "../../../src/daemon/config.ts";
import { ConsentGate, type ConsentResult } from "../../../src/daemon/consent.ts";
import { Lifecycle } from "../../../src/daemon/lifecycle.ts";
import type { Paths } from "../../../src/daemon/main.ts";
import type { Envelope } from "../../../src/protocol/envelope.ts";
import { PeerBusError } from "../../../src/protocol/errors.ts";
import { ASK_MAX_CONTEXT_BYTES } from "../../../src/protocol/limits.ts";
import type { ClientFrame, MailItem } from "../../../src/shared/ipc.ts";
import peerbus, { type PeerBusDeps } from "../../../src/extension/index.ts";
import { askIn, FakeIpc, fakeCtx, fakePi, mailItem, STATUS, type FakeCtx, type FakeCtxOptions, type FakePi } from "./fake.ts";

const CONFIG: Config = {
  self: { id: "rea", listen: { mode: "loopback", port: 9737 } },
  peers: { luxvtz: { host: "127.0.0.1", port: 9737, node: "luxvtz.tail1234.ts.net", ask: "confirm" } },
  daemon: { script: null },
};
const READY = { ipcPath: "/tmp/ipc.sock", ipcToken: "token" };

const roots: string[] = [];

afterEach(async () => {
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

async function tempPaths(): Promise<Paths> {
  const root = await mkdtemp(join(tmpdir(), "peerbus-ext-"));
  roots.push(root);
  return { root, config: join(root, "config.json"), keys: join(root, "keys") };
}

interface Setup {
  pi: FakePi;
  host: FakeCtx;
  ipc: FakeIpc;
  /** `undefined` means daemon.json is absent; a number answers "absent" that many times first. */
  ready: { value: typeof READY | undefined; missing: number };
  spawned: string[][];
  logs: string[];
  fire(event: string): Promise<void>;
}

async function setup(options: FakeCtxOptions = {}, overrides: Partial<PeerBusDeps> = {}): Promise<Setup> {
  const pi = fakePi();
  const host = fakeCtx({ mode: "tui", ...options });
  const ipc = new FakeIpc();
  const ready: Setup["ready"] = { value: READY, missing: 0 };
  const spawned: string[][] = [];
  const logs: string[] = [];
  const paths = await tempPaths();
  const bundledScript = join(paths.root, "main.ts");
  await writeFile(bundledScript, "");
  peerbus(pi.pi, {
    nowMs: () => Date.now(),
    bunPath: "bun",
    spawn: (command, args) => {
      spawned.push([command, ...args]);
      return { unref: () => {} };
    },
    bundledScript,
    paths,
    readReady: async () => (ready.missing > 0 ? ((ready.missing -= 1), undefined) : ready.value),
    readConfig: async () => CONFIG,
    createIpc: (ipcPath, ipcToken, identity) => {
      ipc.created.push({ ipcPath, ipcToken, identity });
      return ipc;
    },
    log: (message) => logs.push(message),
    ...overrides,
  });
  const fire = async (event: string): Promise<void> => {
    await pi.handlers.get(event)!(undefined, host.ctx);
  };
  return { pi, host, ipc, ready, spawned, logs, fire };
}

/** Lets every already-resolved promise chain of an `ask` settle. */
async function settle(): Promise<void> {
  for (let i = 0; i < 24; i += 1) await Promise.resolve();
}

describe("registration", () => {
  test("registers the label, the tools, the command, the renderer and the three lifecycle handlers", async () => {
    const fake = await setup();
    expect(fake.pi.labels).toEqual(["PeerBus"]);
    expect([...fake.pi.tools.keys()]).toEqual(["peerbus_say", "peerbus_ask", "peerbus_inbox", "peerbus_status"]);
    expect([...fake.pi.commands.keys()]).toEqual(["peerbus"]);
    expect(fake.pi.renderers.map((entry) => entry.customType)).toEqual(["peerbus.mail"]);
    expect([...fake.pi.handlers.keys()]).toEqual(["session_start", "agent_end", "session_shutdown"]);
  });
});

describe("session_start", () => {
  test("connects with the session identity and pulls as the primary session", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    expect(fake.ipc.created).toEqual([
      {
        ipcPath: "/tmp/ipc.sock",
        ipcToken: "token",
        identity: { agent: "main", kind: "main", sessionId: "session-1", pid: process.pid },
      },
    ]);
    expect(fake.ipc.requested.map(([frame]) => frame.t)).toEqual(["pull"]);
    expect(fake.host.statuses).toEqual([["peerbus", "✉ 0"]]);
    expect(fake.host.notes).toEqual([]);
  });

  test("a sub-agent connects but never drains", async () => {
    const fake = await setup({ kind: "sub" });
    await fake.fire("session_start");
    expect(fake.ipc.created[0]!.identity.kind).toBe("sub");
    expect(fake.ipc.requested).toEqual([]);
  });

  test("drains the spool the daemon reports", async () => {
    const fake = await setup();
    fake.ipc.answers["pull"] = { t: "inbox.items", id: "x", items: [mailItem("spooled")], scanned: 1, truncated: false };
    await fake.fire("session_start");
    expect(fake.pi.sent).toHaveLength(1);
    expect(fake.pi.sent[0]!.payload.details).toMatchObject({ id: "spooled", kind: "say" });
  });

  test("a pull the daemon refuses leaves the mail alone", async () => {
    const fake = await setup();
    fake.ipc.answers["pull"] = { t: "error", id: "x", code: "unsupported", message: "pull is reserved for the primary session" };
    await fake.fire("session_start");
    expect(fake.pi.sent).toEqual([]);
  });

  test("a pull that answers with something else is ignored", async () => {
    const fake = await setup();
    fake.ipc.answers["pull"] = STATUS;
    await fake.fire("session_start");
    expect(fake.pi.sent).toEqual([]);
  });

  test("a failed drain is logged and does not throw", async () => {
    const fake = await setup();
    fake.ipc.requestError = new PeerBusError("timeout", "ipc request timed out");
    await fake.fire("session_start");
    expect(fake.logs).toEqual(["peerbus: drain failed: timeout"]);
  });

  test("a tool call on a connected session goes through the daemon", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    const result = await fake.pi.tools.get("peerbus_say")!.execute("call-1", { to: "luxvtz", text: "hi" });
    expect(result).toEqual({ content: [{ type: "text", text: "delivered" }], details: { outcome: "delivered", kind: "inbox", to: "luxvtz" } });
    expect(fake.ipc.requested.map(([frame]) => frame.t)).toEqual(["pull", "say"]);
  });

  test("the inbox tool reports what it returned as delivered", async () => {
    const fake = await setup();
    fake.ipc.answers["inbox"] = { t: "inbox.items", id: "x", items: [mailItem("kept")], scanned: 1, truncated: false };
    await fake.fire("session_start");
    await fake.pi.tools.get("peerbus_inbox")!.execute("call-1", {});
    expect(fake.ipc.sent).toEqual([{ t: "delivered", ids: ["kept"] }]);
  });
});

describe("mail delivery", () => {
  test("a say envelope produces exactly one aside message and a delivered frame", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    fake.ipc.push({ t: "mail", ...mailItem("mail-1") });
    expect(fake.pi.sent).toHaveLength(1);
    expect(fake.pi.sent[0]!.options).toEqual({ deliverAs: "aside" });
    expect(fake.pi.sent[0]!.payload.attribution).toBe("agent");
    expect(fake.pi.sent[0]!.payload.customType).toBe("peerbus.mail");
    expect(fake.pi.sent[0]!.payload.content).toContain("[peerbus mail] from=luxvtz node=luxvtz.tail1234.ts.net id=mail-1");
    expect(fake.ipc.sent).toEqual([{ t: "delivered", ids: ["mail-1"] }]);
  });

  test("an inbox envelope is appended for the next turn without waking anyone", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    // An absent field must be absent, as on the wire: build the envelope without the keys.
    const env: MailItem["envelope"] = { id: "mail-2", kind: "inbox", from: "luxvtz", to: "rea", hop: 0, text: "hi" };
    fake.ipc.push({ t: "mail", envelope: env });
    expect(fake.pi.sent).toHaveLength(1);
    expect(fake.pi.sent[0]!.options).toEqual({ deliverAs: "nextTurn" });
    expect(fake.ipc.sent).toEqual([{ t: "delivered", ids: ["mail-2"] }]);
  });

  test("a blob path from the daemon is appended to the injected text", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    const sha = "c".repeat(64);
    fake.ipc.push({ t: "mail", ...mailItem("mail-3", { blob: { sha256: sha, size: 3, name: "a.txt" } }), blobPath: "/store/cc" });
    expect(fake.pi.sent[0]!.payload.content).toContain(`[peerbus blob] sha256=${sha} path=/store/cc`);
  });

  test("an envelope without a blob digest still renders the blob line", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    fake.ipc.push({ t: "mail", ...mailItem("mail-4"), blobPath: "/store/x" });
    expect(fake.pi.sent[0]!.payload.content).toContain("[peerbus blob] sha256=- path=/store/x");
  });

  test("an unknown peer falls back to its id as the node", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    fake.ipc.push({ t: "mail", ...mailItem("mail-5", { from: "ghost" }) });
    expect(fake.pi.sent[0]!.payload.content).toContain("from=ghost node=ghost ");
  });

  test("the per-turn cap holds the rest until the turn ends", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    for (const id of ["a", "b", "c", "d"]) fake.ipc.push({ t: "mail", ...mailItem(id) });
    expect(fake.pi.sent.map((entry) => entry.payload.details?.["id"])).toEqual(["a", "b", "c"]);
    expect(fake.ipc.sent).toEqual([{ t: "delivered", ids: ["a"] }, { t: "delivered", ids: ["b"] }, { t: "delivered", ids: ["c"] }]);
    await fake.fire("agent_end");
    expect(fake.pi.sent.map((entry) => entry.payload.details?.["id"])).toEqual(["a", "b", "c", "d"]);
  });

  test("a say past the wake budget degrades to the next turn", async () => {
    let now = 0;
    const fake = await setup({}, { nowMs: () => (now += 1_000) });
    await fake.fire("session_start");
    for (let turn = 0; turn < 7; turn += 1) {
      for (let index = 0; index < 3; index += 1) fake.ipc.push({ t: "mail", ...mailItem(`m-${turn}-${index}`) });
      await fake.fire("agent_end");
    }
    expect(fake.pi.sent).toHaveLength(21);
    const modes = fake.pi.sent.map((entry) => entry.options?.deliverAs);
    expect(modes.slice(0, 20).every((mode) => mode === "aside")).toBe(true);
    expect(modes[20]).toBe("nextTurn");
  });

  test("a host that refuses the message gets no delivered frame", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    fake.pi.throwOnSend = new PeerBusError("internal", "session disposed");
    fake.ipc.push({ t: "mail", ...mailItem("mail-6") });
    expect(fake.logs).toEqual(["peerbus: delivery failed: internal"]);
    expect(fake.ipc.sent).toEqual([]);
  });
});

describe("agent_end", () => {
  test("a sub-agent resets its cap but never drains", async () => {
    const fake = await setup({ kind: "sub" });
    await fake.fire("session_start");
    for (const id of ["a", "b", "c", "d"]) fake.ipc.push({ t: "mail", ...mailItem(id) });
    expect(fake.pi.sent).toHaveLength(3);
    await fake.fire("agent_end");
    expect(fake.pi.sent).toHaveLength(4);
    expect(fake.ipc.requested).toEqual([]);
  });

  test("without a session there is nothing to flush", async () => {
    const fake = await setup({}, { readConfig: async () => undefined });
    await fake.fire("session_start");
    await fake.fire("agent_end");
    expect(fake.pi.sent).toEqual([]);
  });
});

describe("session_shutdown", () => {
  test("closes the client and leaves the daemon running", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    await fake.fire("session_shutdown");
    expect(fake.ipc.closed).toBe(1);
    expect(fake.spawned).toEqual([]);
    // The tools are still registered and now report that there is no session.
    const result = await fake.pi.tools.get("peerbus_say")!.execute("call-1", { to: "luxvtz", text: "hi" });
    expect(result.isError).toBe(true);
    expect(result.details).toEqual({ code: "unsupported" });
  });

  test("shutting down twice is safe", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    await fake.fire("session_shutdown");
    await fake.fire("session_shutdown");
    expect(fake.ipc.closed).toBe(1);
  });

  test("an inbox tool call after shutdown drops its delivered frame", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    await fake.fire("session_shutdown");
    await fake.pi.tools.get("peerbus_inbox")!.execute("call-1", {});
    expect(fake.ipc.sent).toEqual([]);
  });
});

describe("ask", () => {
  /** Distinctive enough that any leak into the dialog is unambiguous. */
  const QUESTION = "QUOKKA-7411: what is the airspeed of an unladen swallow";

  test("the consent frame goes out before the side turn, and the reply after it", async () => {
    const fake = await setup({ answer: "42" });
    await fake.fire("session_start");
    fake.ipc.push(askIn({ question: QUESTION }));
    await settle();
    expect(fake.ipc.sent).toEqual([
      { t: "consent", id: "ask-1", allow: true },
      { t: "reply", id: "ask-1", ok: true, text: "42" },
    ]);
    expect(fake.host.ephemeral).toHaveLength(1);
    // The dialog names the peer, the node and the limit, and carries nothing of the question.
    const dialog = fake.host.dialogs[0]!;
    expect(dialog).toContain("luxvtz");
    expect(dialog).toContain("luxvtz.tail1234.ts.net");
    expect(dialog).toContain("512");
    expect(dialog).not.toContain(QUESTION);
    for (const word of ["QUOKKA-7411", "airspeed", "unladen", "swallow"]) expect(dialog).not.toContain(word);
  });

  test("a refused consent spends no token and ends the grant", async () => {
    const fake = await setup({ confirm: false });
    await fake.fire("session_start");
    fake.ipc.push(askIn({ question: QUESTION }));
    await settle();
    expect(fake.ipc.sent).toEqual([{ t: "consent", id: "ask-1", allow: false }]);
    expect(fake.host.ephemeral).toEqual([]);
  });

  test("a confirm ask in a session with no UI is refused without asking anyone", async () => {
    const fake = await setup({ mode: "rpc" });
    await fake.fire("session_start");
    fake.ipc.push(askIn());
    await settle();
    expect(fake.host.dialogs).toEqual([]);
    expect(fake.host.ephemeral).toEqual([]);
    expect(fake.ipc.sent).toEqual([{ t: "consent", id: "ask-1", allow: false }]);
  });

  test("an allow-policy ask shows no dialog and sends no consent frame", async () => {
    const fake = await setup({ answer: "42" });
    await fake.fire("session_start");
    fake.ipc.push(askIn({ consentRequired: false }));
    await settle();
    expect(fake.host.dialogs).toEqual([]);
    expect(fake.ipc.sent).toEqual([{ t: "reply", id: "ask-1", ok: true, text: "42" }]);
  });

  test("a failing dialog leaves the grant refused and is logged", async () => {
    const fake = await setup({ confirm: new PeerBusError("internal", "no ui") });
    await fake.fire("session_start");
    fake.ipc.push(askIn());
    await settle();
    expect(fake.logs).toEqual(["peerbus: ask failed: internal"]);
    expect(fake.ipc.sent).toEqual([{ t: "consent", id: "ask-1", allow: false }]);
  });

  describe("through a real ConsentGate", () => {
    /**
     * The real gate, policy `confirm`, driven exactly as the daemon drives it: `request` pushes
     * `ask.in` into the extension, and every frame the extension writes goes back into the gate.
     */
    class GateIpc extends FakeIpc {
      readonly gate: ConsentGate;

      constructor() {
        super();
        this.gate = new ConsentGate({
          policy: () => "confirm",
          deliver: (frame) => {
            // The daemon writes to the socket; the extension sees it on a later tick.
            queueMicrotask(() => this.push(frame));
            return true;
          },
          node: () => "luxvtz.example",
          nowMs: () => Date.now(),
          log: () => {},
          consentTimeoutMs: 1_000,
        });
      }

      override send(frame: ClientFrame): void {
        super.send(frame);
        if (frame.t === "consent") this.gate.answer(frame.id, frame.allow);
        else if (frame.t === "reply") {
          const result: ConsentResult =
            frame.ok && frame.text !== undefined ? { ok: true, text: frame.text } : { ok: false, code: frame.code ?? "internal" };
          this.gate.settle(frame.id, result);
        }
      }
    }

    function askEnvelope(id: string): Envelope {
      return {
        id,
        kind: "ask",
        from: "luxvtz",
        to: "rea",
        hop: 0,
        text: QUESTION,
        ask: { maxTokens: 512, maxContextBytes: ASK_MAX_CONTEXT_BYTES, timeoutMs: 5_000 },
      };
    }

    test("a granted confirm ask settles the gate with the side turn's text", async () => {
      const ipc = new GateIpc();
      const fake = await setup({ answer: "42" }, { createIpc: () => ipc });
      await fake.fire("session_start");
      await expect(ipc.gate.request(askEnvelope("ask-1"))).resolves.toEqual({ ok: true, text: "42" });
      expect(fake.host.ephemeral).toHaveLength(1);
      expect(ipc.sent).toEqual([
        { t: "consent", id: "ask-1", allow: true },
        { t: "reply", id: "ask-1", ok: true, text: "42" },
      ]);
      expect(ipc.gate.pending).toBe(0);
    });

    test("a refused confirm ask denies the peer and never reaches the model", async () => {
      const ipc = new GateIpc();
      const fake = await setup({ confirm: false }, { createIpc: () => ipc });
      await fake.fire("session_start");
      await expect(ipc.gate.request(askEnvelope("ask-2"))).resolves.toEqual({ ok: false, code: "consent_denied" });
      expect(fake.host.ephemeral).toEqual([]);
      expect(ipc.sent).toEqual([{ t: "consent", id: "ask-2", allow: false }]);
      expect(ipc.gate.pending).toBe(0);
    });

    test("a confirm ask in a session with no UI is denied by the gate", async () => {
      const ipc = new GateIpc();
      const fake = await setup({ mode: "rpc" }, { createIpc: () => ipc });
      await fake.fire("session_start");
      await expect(ipc.gate.request(askEnvelope("ask-3"))).resolves.toEqual({ ok: false, code: "consent_denied" });
      expect(fake.host.dialogs).toEqual([]);
      expect(fake.host.ephemeral).toEqual([]);
      expect(ipc.gate.pending).toBe(0);
    });
  });
});

describe("reconnect", () => {
  /** Fires the retry the client scheduled on the host's timer and lets the handshake settle. */
  async function retry(fake: Setup): Promise<void> {
    for (const timer of fake.host.timers.splice(0)) timer();
    await settle();
  }

  test("a client that reconnects restores the tools and the consent path", async () => {
    const fake = await setup({ answer: "42" });
    fake.ipc.connectError = new PeerBusError("internal", "ipc connection closed");
    await fake.fire("session_start");
    expect(fake.host.statuses).toEqual([["peerbus", "offline"]]);
    const offline = await fake.pi.tools.get("peerbus_say")!.execute("call-1", { to: "luxvtz", text: "hi" });
    expect(offline.details).toEqual({ code: "unsupported" });
    expect(fake.ipc.requested).toEqual([]);

    fake.ipc.connectError = undefined;
    await retry(fake);

    const sent = await fake.pi.tools.get("peerbus_say")!.execute("call-2", { to: "luxvtz", text: "hi" });
    expect(sent.isError).toBeUndefined();
    expect(fake.ipc.requested.map(([frame]) => frame.t)).toEqual(["say"]);
    // The consent frame of a reconnected session reaches the wire, so an approval is never lost.
    fake.ipc.push(askIn());
    await settle();
    expect(fake.host.dialogs).toHaveLength(1);
    expect(fake.ipc.sent).toEqual([
      { t: "consent", id: "ask-1", allow: true },
      { t: "reply", id: "ask-1", ok: true, text: "42" },
    ]);
  });

  test("an ask that arrives while disconnected is refused without a dialog", async () => {
    const fake = await setup({ answer: "42" });
    await fake.fire("session_start");
    // The connection dies; the request that notices it drops the client and schedules a retry.
    fake.ipc.requestError = new PeerBusError("internal", "ipc connection closed");
    const dropped = await fake.pi.tools.get("peerbus_status")!.execute("call-1", {});
    expect(dropped.details).toEqual({ code: "internal" });

    fake.ipc.push(askIn());
    await settle();
    expect(fake.host.dialogs).toEqual([]);
    expect(fake.host.ephemeral).toEqual([]);
    expect(fake.logs).toContain("peerbus: ask ask-1 refused, the daemon is not connected");
    // The refusal leaves with the reconnected session; the grant ends denied, never approved.
    await retry(fake);
    expect(fake.ipc.sent).toEqual([{ t: "consent", id: "ask-1", allow: false }]);
  });

  test("an approval sent on a dead session never reaches the wire and the dialog is not shown", async () => {
    const fake = await setup({ answer: "42" });
    fake.ipc.connectError = new PeerBusError("internal", "ipc connection closed");
    await fake.fire("session_start");

    fake.ipc.push(askIn());
    await settle();
    expect(fake.host.dialogs).toEqual([]);
    expect(fake.host.ephemeral).toEqual([]);

    fake.ipc.connectError = undefined;
    await retry(fake);
    expect(fake.ipc.sent).toEqual([{ t: "consent", id: "ask-1", allow: false }]);
    expect(fake.host.dialogs).toEqual([]);
  });
});

describe("offline", () => {
  test("no config: status, one notification and tools that report unsupported", async () => {
    const fake = await setup({}, { readConfig: async () => undefined });
    await fake.fire("session_start");
    expect(fake.host.statuses).toEqual([["peerbus", "offline"]]);
    expect(fake.host.notes).toEqual([
      ["PeerBus is offline: no config; run: bun run peerbus -- pair. See README.md", "warning"],
    ]);
    const result = await fake.pi.tools.get("peerbus_status")!.execute("call-1", {});
    expect(result).toEqual({
      content: [{ type: "text", text: "unsupported: peerbus daemon is not connected" }],
      details: { code: "unsupported" },
      isError: true,
    });
  });

  test("the notification is shown once per session", async () => {
    const fake = await setup({}, { readConfig: async () => undefined });
    await fake.fire("session_start");
    await fake.fire("agent_end");
    expect(fake.host.notes).toHaveLength(1);
  });

  test("no daemon script", async () => {
    const paths = await tempPaths();
    const fake = await setup({}, { bundledScript: join(paths.root, "missing.ts"), paths });
    fake.ready.value = undefined;
    await fake.fire("session_start");
    expect(fake.host.notes[0]![0]).toContain("no daemon script");
    expect(fake.spawned).toEqual([]);
  });

  test("bun is not in PATH", async () => {
    const fake = await setup({}, { bunPath: null });
    fake.ready.value = undefined;
    await fake.fire("session_start");
    expect(fake.host.notes[0]![0]).toContain("bun is not in PATH");
    expect(fake.spawned).toEqual([]);
  });

  test("the bundled script is started and the session waits for daemon.json", async () => {
    const fake = await setup();
    fake.ready.missing = 1; // absent at the pre-check, present on the first poll
    await fake.fire("session_start");
    expect(fake.spawned).toHaveLength(1);
    expect(fake.spawned[0]![0]).toBe("bun");
    expect(fake.spawned[0]![2]).toBe("serve");
    expect(fake.spawned[0]![1]).toEndWith(join("main.ts"));
    expect(fake.host.notes).toEqual([]);
    // The one heartbeat of the connected session is the only timer the host holds.
    expect(fake.host.timers).toHaveLength(1);
  });

  test("the extension spawns a daemon when the ready file is stale", async () => {
    let now = 0;
    const paths = await tempPaths();
    const stale = join(paths.root, "run", "daemon.json");
    await mkdir(join(paths.root, "run"), { recursive: true });
    // What a daemon that died without releasing leaves behind.
    await writeFile(stale, `${JSON.stringify({ pid: 2_147_483_646, ipcPath: join(paths.root, "run", "ipc.sock"), ipcToken: "stale", listen: "127.0.0.1:9737", startedAt: 1 })}\n`);
    const lifecycle = new Lifecycle(paths.root, () => Date.now());
    const fake = await setup(
      { timers: "immediate" },
      {
        paths,
        nowMs: () => (now += 1_000),
        readReady: async () => {
          const ready = await lifecycle.readReady();
          return ready === undefined ? undefined : { ipcPath: ready.ipcPath, ipcToken: ready.ipcToken };
        },
      },
    );

    await fake.fire("session_start");
    // The dead record reads as no daemon, so the session starts one instead of reporting offline
    // forever; the scripted spawn writes no record, so the wait for one runs out.
    expect(fake.spawned).toHaveLength(1);
    expect(fake.spawned[0]![0]).toBe("bun");
    expect(fake.spawned[0]![2]).toBe("serve");
    await expect(stat(stale)).rejects.toThrow();
    expect(fake.host.notes[0]![0]).toContain("the daemon did not start");
  });

  test("the configured script is used when the bundled one is missing", async () => {
    const paths = await tempPaths();
    const configured = join(paths.root, "configured.ts");
    await writeFile(configured, "");
    const fake = await setup(
      {},
      { bundledScript: join(paths.root, "missing.ts"), paths, readConfig: async () => ({ ...CONFIG, daemon: { script: configured } }) },
    );
    fake.ready.missing = 1;
    await fake.fire("session_start");
    expect(fake.spawned).toEqual([["bun", configured, "serve"]]);
  });

  test("a daemon that never writes daemon.json leaves the session offline", async () => {
    let now = 0;
    const fake = await setup({ timers: "immediate" }, { nowMs: () => (now += 1_000) });
    fake.ready.value = undefined;
    await fake.fire("session_start");
    expect(fake.host.notes[0]![0]).toContain("the daemon did not start");
    expect(fake.host.timers.length).toBeGreaterThan(0);
  });

  test("a daemon that refuses the connection leaves the session offline", async () => {
    const fake = await setup();
    fake.ipc.connectError = new PeerBusError("peer_identity_mismatch", "ipc token rejected");
    await fake.fire("session_start");
    expect(fake.host.notes[0]![0]).toContain("the daemon is not answering");
    expect(fake.host.statuses).toEqual([["peerbus", "offline"]]);
  });
});

describe("/peerbus", () => {
  test("prints the daemon status", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    await fake.pi.commands.get("peerbus")!.handler("", fake.host.ctx as ExtensionContext);
    expect(fake.host.notes.at(-1)).toEqual([JSON.stringify(STATUS), "info"]);
  });

  test("reports an offline session", async () => {
    const fake = await setup({}, { readConfig: async () => undefined });
    await fake.fire("session_start");
    await fake.pi.commands.get("peerbus")!.handler("", fake.host.ctx as ExtensionContext);
    expect(fake.host.notes.at(-1)).toEqual(["PeerBus is offline", "info"]);
  });

  test("reports the code the daemon answered with", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    fake.ipc.answers["status"] = { t: "error", id: "x", code: "spool_full", message: "full" };
    await fake.pi.commands.get("peerbus")!.handler("", fake.host.ctx as ExtensionContext);
    expect(fake.host.notes.at(-1)).toEqual(["peerbus: daemon reported spool_full", "info"]);
  });

  test("reports an unexpected answer", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    fake.ipc.answers["status"] = { t: "welcome", self: "rea", peers: [], mode: "loopback" };
    await fake.pi.commands.get("peerbus")!.handler("", fake.host.ctx as ExtensionContext);
    expect(fake.host.notes.at(-1)).toEqual(["peerbus: daemon reported internal", "info"]);
  });

  test("reports a thrown error by code", async () => {
    const fake = await setup();
    await fake.fire("session_start");
    fake.ipc.requestError = new PeerBusError("timeout", "ipc request timed out");
    await fake.pi.commands.get("peerbus")!.handler("", fake.host.ctx as ExtensionContext);
    expect(fake.host.notes.at(-1)).toEqual(["peerbus: timeout", "info"]);
  });
});
