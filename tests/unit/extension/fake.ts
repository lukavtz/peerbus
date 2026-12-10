import type { ExtensionAPI, ExtensionContext } from "@oh-my-pi/pi-coding-agent";
import type { IpcLike } from "../../../src/extension/client.ts";
import type { ToolResult } from "../../../src/extension/tools.ts";
import type { IpcIdentity, RequestFrame } from "../../../src/shared/ipc-client.ts";
import type { AskInFrame, ClientFrame, DaemonFrame, MailItem } from "../../../src/shared/ipc.ts";

export interface RegisteredTool {
  name: string;
  label: string;
  description: string;
  approval?: string;
  execute(toolCallId: string, params: Record<string, unknown>): Promise<ToolResult>;
}

export interface SentMessage {
  payload: { customType: string; content: string; display?: boolean; attribution?: string; details?: Record<string, unknown> };
  options: { deliverAs?: string; triggerTurn?: boolean } | undefined;
}

export interface FakePi {
  pi: ExtensionAPI;
  tools: Map<string, RegisteredTool>;
  commands: Map<string, { description?: string; handler(args: string, ctx: ExtensionContext): Promise<void> }>;
  renderers: Array<{ customType: string; renderer(message: { details?: unknown; content: unknown }): unknown }>;
  labels: string[];
  sent: SentMessage[];
  handlers: Map<string, (event: unknown, ctx: ExtensionContext) => unknown>;
  logs: string[];
  /** Set to make `pi.sendMessage` throw, as a host with a dead session would. */
  throwOnSend: Error | undefined;
}

/** `pi` with every registration recorded; the zod stand-in only has to build a shape. */
export function fakePi(): FakePi {
  const state: FakePi = {
    tools: new Map(),
    commands: new Map(),
    renderers: [],
    labels: [],
    sent: [],
    handlers: new Map(),
    logs: [],
    throwOnSend: undefined,
    pi: undefined as unknown as ExtensionAPI,
  };
  const schema = (): Record<string, () => unknown> => {
    const self: Record<string, () => unknown> = {};
    for (const name of ["optional", "describe", "int", "positive"]) self[name] = () => self;
    return self;
  };
  state.pi = {
    logger: { warn: (message: string) => void state.logs.push(message) },
    zod: { string: schema, number: schema, object: (shape: unknown) => shape },
    registerTool: (tool: RegisteredTool) => void state.tools.set(tool.name, tool),
    registerCommand: (name: string, options: FakePi["commands"] extends Map<string, infer V> ? V : never) =>
      void state.commands.set(name, options),
    registerMessageRenderer: (customType: string, renderer: FakePi["renderers"][number]["renderer"]) =>
      void state.renderers.push({ customType, renderer }),
    setLabel: (label: string) => void state.labels.push(label),
    sendMessage: (payload: SentMessage["payload"], options: SentMessage["options"]) => {
      if (state.throwOnSend !== undefined) throw state.throwOnSend;
      state.sent.push({ payload, options });
    },
    on: (event: string, handler: FakePi["handlers"] extends Map<string, infer V> ? V : never) =>
      void state.handlers.set(event, handler),
  } as unknown as ExtensionAPI;
  return state;
}

export interface FakeCtx {
  ctx: ExtensionContext;
  statuses: Array<[string, string | undefined]>;
  notes: Array<[string, string | undefined]>;
  dialogs: string[];
  timers: Array<() => void>;
  ephemeral: Array<Record<string, unknown>>;
  options: FakeCtxOptions;
}

export interface FakeCtxOptions {
  kind?: "main" | "sub";
  mode?: string;
  /** What the consent dialog answers; an `Error` makes it reject. */
  confirm?: boolean | Error;
  answer?: string;
  /** What `runEphemeralTurn` throws instead of answering. */
  ephemeralError?: Error;
  /** `record` keeps timers for the test to fire; `immediate` runs them on the microtask queue. */
  timers?: "record" | "immediate";
}

export function fakeCtx(options: FakeCtxOptions = {}): FakeCtx {
  const statuses: Array<[string, string | undefined]> = [];
  const notes: Array<[string, string | undefined]> = [];
  const dialogs: string[] = [];
  const timers: Array<() => void> = [];
  const ephemeral: Array<Record<string, unknown>> = [];
  const ctx = {
    mode: options.mode ?? "rpc",
    agent: { kind: options.kind ?? "main", id: "Main", name: "main", depth: 0 },
    ui: {
      confirm: async (_title: string, message: string) => {
        dialogs.push(message);
        if (options.confirm instanceof Error) throw options.confirm;
        return options.confirm ?? true;
      },
      notify: (message: string, type?: string) => void notes.push([message, type]),
      setStatus: (key: string, text: string | undefined) => void statuses.push([key, text]),
    },
    sessionManager: { getSessionId: () => "session-1" },
    setTimeout: (fn: () => void) => {
      timers.push(fn);
      if (options.timers === "immediate") queueMicrotask(fn);
      return undefined;
    },
    runEphemeralTurn: async (call: Record<string, unknown>) => {
      ephemeral.push(call);
      if (options.ephemeralError !== undefined) throw options.ephemeralError;
      return { replyText: options.answer ?? "the answer" };
    },
  };
  return { ctx: ctx as unknown as ExtensionContext, statuses, notes, dialogs, timers, ephemeral, options };
}

export const WELCOME: DaemonFrame = { t: "welcome", self: "rea", peers: ["luxvtz"], mode: "loopback" };

export const STATUS: DaemonFrame = {
  t: "status",
  id: "x",
  self: "rea",
  peers: ["luxvtz"],
  mode: "loopback",
  listen: "127.0.0.1:9737",
  connections: 0,
  clients: 1,
  pid: 10,
  startedAt: 5,
};

export function mailItem(id = "mail-1", extra: Partial<MailItem["envelope"]> = {}): MailItem {
  return { envelope: { id, kind: "say", from: "luxvtz", to: "rea", agent: "main", hop: 0, text: "hi", ...extra } };
}

export function askIn(extra: Partial<AskInFrame> = {}): AskInFrame {
  return {
    t: "ask.in",
    id: "ask-1",
    from: "luxvtz",
    node: "luxvtz.tail1234.ts.net",
    maxTokens: 512,
    consentRequired: true,
    questionSha256: "a".repeat(64),
    question: "why?",
    ...extra,
  };
}

/** A scripted `IpcClient`: records what it was given and answers by frame tag. */
export class FakeIpc implements IpcLike {
  readonly created: Array<{ ipcPath: string; ipcToken: string; identity: IpcIdentity }> = [];
  readonly sent: ClientFrame[] = [];
  readonly requested: Array<[RequestFrame, number]> = [];
  closed = 0;
  connectError: Error | undefined;
  requestError: Error | undefined;
  sendError: Error | undefined;
  answers: Partial<Record<RequestFrame["t"], DaemonFrame>> = {};
  handler: ((frame: DaemonFrame) => void) | undefined;

  connect(): Promise<unknown> {
    return this.connectError === undefined ? Promise.resolve(WELCOME) : Promise.reject(this.connectError);
  }

  onFrame(handler: (frame: DaemonFrame) => void): void {
    this.handler = handler;
  }

  send(frame: ClientFrame): void {
    if (this.sendError !== undefined) throw this.sendError;
    this.sent.push(frame);
  }

  request(frame: RequestFrame, timeoutMs: number): Promise<DaemonFrame> {
    this.requested.push([frame, timeoutMs]);
    if (this.requestError !== undefined) return Promise.reject(this.requestError);
    const scripted = this.answers[frame.t];
    if (scripted !== undefined) return Promise.resolve(scripted);
    if (frame.t === "inbox" || frame.t === "pull") {
      return Promise.resolve({ t: "inbox.items", id: "x", items: [], scanned: 0, truncated: false });
    }
    if (frame.t === "status") return Promise.resolve(STATUS);
    return Promise.resolve({ t: "reply", id: "x", ok: true, outcome: "delivered" });
  }

  close(): void {
    this.closed += 1;
  }

  push(frame: DaemonFrame): void {
    this.handler?.(frame);
  }
}
