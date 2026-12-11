import { spawn } from "node:child_process";
import { resolve } from "node:path";
import type { ExtensionAPI, ExtensionContext } from "@oh-my-pi/pi-coding-agent";
import { loadConfig, type Config } from "../daemon/config.ts";
import { Lifecycle } from "../daemon/lifecycle.ts";
import { resolvePaths, type Paths } from "../daemon/main.ts";
import { PeerBusError } from "../protocol/errors.ts";
import { IpcClient, type IpcIdentity } from "../shared/ipc-client.ts";
import type { AskInFrame, DaemonFrame, MailItem } from "../shared/ipc.ts";
import { consentDialog, runAsk } from "./ask.ts";
import { PeerBusClient, codeOf, OFFLINE, type IpcLike, type ReadyInfo } from "./client.ts";
import { resolveDaemonScript, startDaemon, type SpawnFn } from "./daemon-spawn.ts";
import { sayPayload } from "./deliver.ts";
import { registerMailRenderer } from "./render.ts";
import { StatusLine } from "./status.ts";
import { CONTROL_TIMEOUT_MS, INBOX_LIMIT, registerTools, type ToolClient } from "./tools.ts";
import { TurnInjector, WakeBudget } from "./wake.ts";

export interface PeerBusDeps {
  nowMs: () => number;
  bunPath: string | null;
  spawn: SpawnFn;
  bundledScript: string;
  paths: Paths;
  readReady: () => Promise<ReadyInfo | undefined>;
  readConfig: () => Promise<Config | undefined>;
  createIpc: (ipcPath: string, ipcToken: string, identity: IpcIdentity) => IpcLike;
  log: (message: string) => void;
}

const POLL_MS = 100;

export default function peerbus(pi: ExtensionAPI, overrides: Partial<PeerBusDeps> = {}): void {
  const nowMs = overrides.nowMs ?? Date.now;
  const paths = overrides.paths ?? resolvePaths();
  const lifecycle = new Lifecycle(paths.root, nowMs);
  const deps: PeerBusDeps = {
    nowMs,
    bunPath: Bun.which("bun"),
    spawn,
    bundledScript: resolve(import.meta.dir, "../daemon/main.ts"),
    paths,
    readReady: async () => {
      const ready = await lifecycle.readReady();
      return ready === undefined ? undefined : { ipcPath: ready.ipcPath, ipcToken: ready.ipcToken };
    },
    readConfig: async () => {
      try {
        return await loadConfig(paths.config);
      } catch {
        return undefined;
      }
    },
    createIpc: (ipcPath, ipcToken, identity) => new IpcClient(ipcPath, ipcToken, identity),
    log: (message) => pi.logger.warn(message),
    ...overrides,
  };

  const budget = new WakeBudget(deps.nowMs);
  const injector = new TurnInjector();
  const waiting: MailItem[] = [];
  let nodes: Record<string, string> = {};
  let session: PeerBusClient | undefined;
  let notified = false;

  const nodeOf = (peerId: string): string => nodes[peerId] ?? peerId;

  const tools: ToolClient = {
    request: (frame, timeoutMs) => {
      if (session === undefined) return Promise.reject(new PeerBusError("unsupported", OFFLINE));
      return session.request(frame, timeoutMs);
    },
    // `delivered` is fire and forget: the inbox tool has already shown the mail.
    send: (frame) => session?.send(frame),
  };

  /** One injection per envelope; what the per-turn cap refuses waits for the next turn. */
  const inject = (item: MailItem): void => {
    const env = item.envelope;
    if (!injector.take()) {
      waiting.push(item);
      return;
    }
    const payload = sayPayload(env, nodeOf(env.from));
    // The path is built by the local daemon from a validated digest, never from peer input.
    if (item.blobPath !== undefined) {
      payload.content += `\n[peerbus blob] sha256=${payload.details.blobSha256 ?? "-"} path=${item.blobPath}`;
    }
    const wake = env.kind === "say" && budget.admit(env.from);
    try {
      pi.sendMessage(payload, { deliverAs: wake ? "aside" : "nextTurn" });
    } catch (error) {
      deps.log(`peerbus: delivery failed: ${codeOf(error)}`);
      return;
    }
    session?.send({ t: "delivered", ids: [env.id] });
  };

  const flush = (): void => {
    for (const item of waiting.splice(0)) inject(item);
  };

  /** Only the primary session may pull; the daemon answers anyone else with an error. */
  const pull = async (): Promise<void> => {
    if (session === undefined) return;
    let answer: DaemonFrame;
    try {
      answer = await session.request({ t: "pull", limit: INBOX_LIMIT }, CONTROL_TIMEOUT_MS);
    } catch (error) {
      deps.log(`peerbus: drain failed: ${codeOf(error)}`);
      return;
    }
    if (answer.t !== "inbox.items") return;
    for (const item of answer.items) inject(item);
  };

  const ask = (host: ExtensionContext, frame: AskInFrame): void => {
    const request = {
      id: frame.id,
      from: frame.from,
      node: frame.node,
      maxTokens: frame.maxTokens,
      consentRequired: frame.consentRequired,
      question: frame.question,
    };
    const run = async (): Promise<void> => {
      // Without a TUI nobody can approve: a remote peer must never spend tokens in such a session.
      const allowed = !request.consentRequired || (host.mode === "tui" && (await consentDialog(host, request)));
      // The daemon's grant is spent by this frame, so it goes out before the model turn starts.
      if (request.consentRequired) session?.send({ t: "consent", id: frame.id, allow: allowed });
      if (!allowed) return;
      const result = await runAsk(host, { ...request, consentRequired: false }, deps.nowMs);
      session?.send(
        result.ok ? { t: "reply", id: frame.id, ok: true, text: result.text } : { t: "reply", id: frame.id, ok: false, code: result.code },
      );
    };
    run().catch((error: unknown) => {
      deps.log(`peerbus: ask failed: ${codeOf(error)}`);
      // A grant the daemon still holds must end refused, or the sender waits for its own timeout.
      session?.send({ t: "consent", id: frame.id, allow: false });
    });
  };

  const offline = (host: ExtensionContext, line: StatusLine, reason: string): void => {
    line.offline();
    if (notified) return;
    notified = true;
    host.ui.notify(`PeerBus is offline: ${reason}. See README.md`, "warning");
  };

  const pollReady = (host: ExtensionContext, ms: number): Promise<boolean> => {
    const { promise, resolve: settle } = Promise.withResolvers<boolean>();
    const deadline = deps.nowMs() + ms;
    const tick = (): void => {
      void deps.readReady().then((ready) => {
        if (ready !== undefined) settle(true);
        else if (deps.nowMs() >= deadline) settle(false);
        else host.setTimeout(tick, POLL_MS);
      });
    };
    tick();
    return promise;
  };

  pi.setLabel("PeerBus");
  registerTools(pi, tools, nodeOf);
  registerMailRenderer(pi);

  pi.registerCommand("peerbus", {
    description: "Show the PeerBus daemon status",
    handler: async (_args, host) => {
      let text = "PeerBus is offline";
      if (session !== undefined) {
        try {
          const answer = await session.request({ t: "status" }, CONTROL_TIMEOUT_MS);
          text = answer.t === "status" ? JSON.stringify(answer) : `peerbus: daemon reported ${answer.t === "error" ? answer.code : "internal"}`;
        } catch (error) {
          text = `peerbus: ${codeOf(error)}`;
        }
      }
      host.ui.notify(text, "info");
    },
  });

  pi.on("session_start", async (_event, host) => {
    const line = new StatusLine(host);
    const config = await deps.readConfig();
    if (config === undefined) {
      offline(host, line, "no config; run: bun run peerbus -- pair");
      return;
    }
    nodes = Object.fromEntries(Object.entries(config.peers).map(([id, peer]) => [id, peer.node]));
    if ((await deps.readReady()) === undefined) {
      const script = resolveDaemonScript({ bundled: deps.bundledScript, configured: config.daemon.script });
      if (script === undefined) {
        offline(host, line, "no daemon script; set daemon.script in the config");
        return;
      }
      const started = await startDaemon({
        script,
        bunPath: deps.bunPath,
        root: deps.paths.root,
        spawn: deps.spawn,
        waitReady: (ms) => pollReady(host, ms),
        log: deps.log,
      });
      if (!started.ok) {
        offline(host, line, started.reason === "bun-missing" ? "bun is not in PATH" : "the daemon did not start");
        return;
      }
    }
    const client = new PeerBusClient({
      readReady: deps.readReady,
      create: deps.createIpc,
      identity: {
        agent: host.agent.name,
        kind: host.agent.kind,
        sessionId: host.sessionManager.getSessionId(),
        pid: process.pid,
      },
      schedule: (fn, ms) => {
        host.setTimeout(fn, ms);
      },
      log: deps.log,
      onMail: inject,
      onAsk: (frame) => ask(host, frame),
    });
    // Assigned before the handshake: mail that arrives during it must find a session to acknowledge.
    session = client;
    await client.connect();
    if (!client.connected) {
      session = undefined;
      offline(host, line, "the daemon is not answering");
      return;
    }
    line.set(0);
    if (host.agent.kind === "main") await pull();
  });

  pi.on("agent_end", async (_event, host) => {
    injector.reset();
    flush();
    if (host.agent.kind === "main") await pull();
  });

  pi.on("session_shutdown", () => {
    session?.close();
    session = undefined;
  });
}
