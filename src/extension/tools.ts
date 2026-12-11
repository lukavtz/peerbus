import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";
import { PeerBusError, type PeerBusCode } from "../protocol/errors.ts";
import { ASK_TIMEOUT_MS, SAY_TOOL_WAIT_MS } from "../protocol/limits.ts";
import type { RequestFrame } from "../shared/ipc-client.ts";
import type { AskFrame, ClientFrame, DaemonFrame, SayFrame } from "../shared/ipc.ts";
import { renderAnswer, renderMail, sanitizeForTerminal } from "./deliver.ts";

export interface ToolClient {
  request(frame: RequestFrame, timeoutMs: number): Promise<DaemonFrame>;
  send(frame: ClientFrame): void;
}

export interface ToolResult {
  content: [{ type: "text"; text: string }];
  details?: unknown;
  isError?: boolean;
}

/**
 * Display-only: the card goes through the one sanitizer, while `content` still reaches the model
 * intact. OMP's generic card draws result text through its `ansi` node, which keeps SGR
 * sequences and only screens the rest, so the guarantee has to be applied on this side.
 */
function peerTextCard(result: { content: readonly { type: string; text?: string }[] }): { render(width: number): string[] } {
  const text = result.content.map((block) => (block.type === "text" ? (block.text ?? "") : "")).join("\n");
  return { render: (width: number) => sanitizeForTerminal(text).split("\n").map((line) => line.slice(0, width)) };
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
    agent: z
      .string()
      .optional()
      .describe(
        "agent name on the receiving machine; naming an agent wakes that agent at its next step boundary, omitting it leaves the mail in the peer's spool and wakes nobody until that machine drains its inbox",
      ),
    file: z.string().optional().describe("local file to attach by reference"),
  });
  pi.registerTool({
    name: "peerbus_say",
    label: "PeerBus say",
    description:
      "Send mail to a peer machine over the tailnet and report how far it got. Use it to tell another agent something, and `peerbus_ask` instead when you need an answer from that machine's model, `peerbus_inbox` to read mail that arrived for you. `agent` decides delivery: naming one wakes that agent at its next step boundary, omitting it stores the mail in the peer's spool for whoever drains the inbox there. The outcome is one of delivered (the peer acknowledged), duplicate (the peer already holds this envelope, exactly one copy), pending (no acknowledgement yet; the daemon keeps retrying, so report it as pending) or rejected (the peer refused it and the error carries the code).",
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
    description:
      "Ask a peer's model one question through a side turn and return its answer. The answer is paid for by the receiving machine's owner and needs their consent, so it can come back refused. The peer's session and history are untouched: it answers from a throwaway turn, never from its work. Use `peerbus_say` instead when you only want to tell the peer something.",
    parameters: askParams,
    approval: "exec",
    renderResult: (result) => peerTextCard(result),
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
    description:
      "Read undelivered mail from the spool and mark what it returns as delivered. An empty `items` with entries in `skipped` means the mail exists and is addressed to another agent, not that the spool is empty.",
    parameters: inboxParams,
    approval: "read",
    renderResult: (result) => peerTextCard(result),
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
