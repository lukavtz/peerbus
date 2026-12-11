import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";
import { PeerBusError, type PeerBusCode } from "../protocol/errors.ts";
import { ASK_TIMEOUT_MS, SAY_TOOL_WAIT_MS } from "../protocol/limits.ts";
import type { RequestFrame } from "../shared/ipc-client.ts";
import type { AskFrame, ClientFrame, DaemonFrame, SayFrame } from "../shared/ipc.ts";
import { renderAnswer, renderMail } from "./deliver.ts";

export interface ToolClient {
  request(frame: RequestFrame, timeoutMs: number): Promise<DaemonFrame>;
  send(frame: ClientFrame): void;
}

export interface ToolResult {
  content: [{ type: "text"; text: string }];
  details?: unknown;
  isError?: boolean;
}

export const INBOX_LIMIT = 50;
export const CONTROL_TIMEOUT_MS = 10_000;
/** Past the daemon's own `ask` deadline, so the daemon answers first and the tool never races it. */
const ASK_WAIT_MS = ASK_TIMEOUT_MS + 5_000;

function ok(text: string, details: unknown): ToolResult {
  return { content: [{ type: "text", text }], details };
}

function fail(code: PeerBusCode, message: string): ToolResult {
  return { content: [{ type: "text", text: `${code}: ${message}` }], details: { code }, isError: true };
}

async function call(client: ToolClient, frame: RequestFrame, timeoutMs: number): Promise<DaemonFrame | ToolResult> {
  try {
    return await client.request(frame, timeoutMs);
  } catch (error) {
    if (error instanceof PeerBusError) return fail(error.code, error.detail ?? error.code);
    return fail("internal", "unexpected failure");
  }
}

function unexpected(answer: DaemonFrame): ToolResult {
  return answer.t === "error" ? fail(answer.code, answer.message) : fail("internal", "unexpected answer");
}

export function registerTools(pi: ExtensionAPI, client: ToolClient, nodeOf: (peerId: string) => string): void {
  const z = pi.zod;

  const sayParams = z.object({
    to: z.string().describe("peer id"),
    text: z.string().describe("message body"),
    agent: z.string().optional().describe("agent name on the receiving machine; omit for the inbox"),
    file: z.string().optional().describe("local file to attach by reference"),
  });
  pi.registerTool({
    name: "peerbus_say",
    label: "PeerBus say",
    description: "Send mail to a peer agent over the tailnet; reports delivered, duplicate, pending or rejected.",
    parameters: sayParams,
    approval: "exec",
    async execute(_toolCallId, params) {
      const frame: SayFrame = { t: "say", to: params.to, text: params.text };
      if (params.agent !== undefined) frame.agent = params.agent;
      if (params.file !== undefined) frame.file = params.file;
      const answer = await call(client, frame, SAY_TOOL_WAIT_MS);
      if ("content" in answer) return answer;
      if (answer.t !== "reply") return unexpected(answer);
      const outcome = answer.outcome;
      if (outcome === undefined) return fail("internal", "daemon reported no outcome");
      if (outcome === "rejected") return fail(answer.code ?? "internal", "peer rejected the envelope");
      // Without an agent the daemon sends an inbox envelope: delivered, but it wakes nobody.
      return ok(outcome, { outcome, kind: params.agent === undefined ? "inbox" : "say", to: params.to });
    },
  });

  const askParams = z.object({
    to: z.string().describe("peer id"),
    question: z.string().describe("the question"),
    maxTokens: z.number().int().positive().optional().describe("answer token limit"),
  });
  pi.registerTool({
    name: "peerbus_ask",
    label: "PeerBus ask",
    description: "Ask a peer's model through a side turn that leaves its session and history untouched.",
    parameters: askParams,
    approval: "exec",
    async execute(_toolCallId, params) {
      const frame: AskFrame = { t: "ask", to: params.to, text: params.question };
      if (params.maxTokens !== undefined) frame.maxTokens = params.maxTokens;
      const answer = await call(client, frame, ASK_WAIT_MS);
      if ("content" in answer) return answer;
      if (answer.t !== "reply") return unexpected(answer);
      if (!answer.ok || answer.text === undefined) return fail(answer.code ?? "internal", "peer refused the question");
      return ok(renderAnswer(params.to, answer.id, answer.text), { to: params.to });
    },
  });

  const inboxParams = z.object({
    limit: z.number().int().positive().optional().describe("maximum envelopes to return"),
  });
  pi.registerTool({
    name: "peerbus_inbox",
    label: "PeerBus inbox",
    description: "Read undelivered mail from the spool and mark what it returns as delivered.",
    parameters: inboxParams,
    approval: "read",
    async execute(_toolCallId, params) {
      const answer = await call(client, { t: "inbox", limit: params.limit ?? INBOX_LIMIT }, CONTROL_TIMEOUT_MS);
      if ("content" in answer) return answer;
      if (answer.t !== "inbox.items") return unexpected(answer);
      const items = answer.items;
      if (items.length > 0) client.send({ t: "delivered", ids: items.map((item) => item.envelope.id) });
      const summary = `scanned=${answer.scanned} truncated=${answer.truncated}`;
      const body = items.map((item) => renderMail(item.envelope, nodeOf(item.envelope.from))).join("\n\n");
      return ok(body.length === 0 ? `no mail (${summary})` : `${body}\n\n${summary}`, {
        items,
        scanned: answer.scanned,
        truncated: answer.truncated,
      });
    },
  });

  const statusParams = z.object({});
  pi.registerTool({
    name: "peerbus_status",
    label: "PeerBus status",
    description: "Show the local PeerBus daemon: self id, peers, listen address and connection counts.",
    parameters: statusParams,
    approval: "read",
    async execute() {
      const answer = await call(client, { t: "status" }, CONTROL_TIMEOUT_MS);
      if ("content" in answer) return answer;
      if (answer.t !== "status") return unexpected(answer);
      return ok(JSON.stringify(answer), answer);
    },
  });
}
