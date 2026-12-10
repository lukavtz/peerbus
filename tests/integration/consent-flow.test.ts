import { afterEach, describe, expect, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { ConsentGate } from "../../src/daemon/consent.ts";
import { runAsk, type AskRequest, type AskResult } from "../../src/extension/ask.ts";
import type { Envelope } from "../../src/protocol/envelope.ts";
import { ASK_MAX_CONTEXT_BYTES, CONSENT_TTL_MS } from "../../src/protocol/limits.ts";
import { deadline, startCluster, type Cluster, type Session } from "./helpers/nodes.ts";

/** Distinctive enough that any leak into a dialog or a log line is unambiguous. */
const QUESTION = "QUOKKA-7411: what is the airspeed of an unladen swallow";
/** The question's own words that are long enough to never occur by accident. */
const QUESTION_WORDS = QUESTION.split(" ").filter((word) => word.length >= 6);
const ANSWER = "an unladen swallow flies at forty-two";
const MAX_TOKENS = 512;

let cluster: Cluster | undefined;

afterEach(async () => {
  await cluster?.cleanup();
  cluster = undefined;
});

function askEnvelope(): Envelope {
  return {
    id: randomUUID(),
    kind: "ask",
    from: "a",
    to: "b",
    hop: 0,
    text: QUESTION,
    ask: { maxTokens: MAX_TOKENS, maxContextBytes: ASK_MAX_CONTEXT_BYTES, timeoutMs: 5_000 },
  };
}

function askIn(session: Session): Extract<(typeof session.pushed)[number], { t: "ask.in" }>[] {
  const frames: Extract<(typeof session.pushed)[number], { t: "ask.in" }>[] = [];
  for (const frame of session.pushed) if (frame.t === "ask.in") frames.push(frame);
  return frames;
}

function request(over: Partial<AskRequest> = {}): AskRequest {
  return {
    id: randomUUID(),
    from: "a",
    node: "a.example",
    maxTokens: MAX_TOKENS,
    consentRequired: true,
    question: QUESTION,
    ...over,
  };
}

/** Runs the real extension ask path and returns what it showed the user and what it logged. */
async function runExtension(req: AskRequest): Promise<{ dialogs: string[]; logs: string[]; result: AskResult }> {
  const dialogs: string[] = [];
  const logs: string[] = [];
  const ctx = {
    ui: {
      confirm: async (_title: string, message: string): Promise<boolean> => {
        dialogs.push(message);
        return false;
      },
    },
    log: (line: string) => void logs.push(line),
  };
  const result = await runAsk(ctx, req, () => Date.now());
  return { dialogs, logs, result };
}

describe("ask consent through the real IPC server", () => {
  test("policy allow answers the peer without asking the user", async () => {
    cluster = await startCluster({ ask: { a: "allow" } });
    const b = cluster.node("b");
    const session = await b.ipcClient();
    const link = await cluster.raw("b", "a");
    link.send(askEnvelope());

    const frame = await session.next("ask.in");
    expect(frame.consentRequired).toBe(false);
    expect(frame.maxTokens).toBe(MAX_TOKENS);
    expect(frame.from).toBe("a");
    session.send({ t: "reply", id: frame.id, ok: true, text: ANSWER });

    const reply = await link.until("ask.reply");
    expect(reply).toMatchObject({ from: "b", to: "a", replyTo: frame.id, ok: true, text: ANSWER });

    // The extension runs the side turn straight away: no prompt is shown, no question text is logged.
    const prompted = await runExtension(request({ consentRequired: false }));
    expect(prompted.dialogs).toEqual([]);
    for (const line of [...b.logs, ...prompted.logs]) expect(line).not.toContain(QUESTION);
  });

  test("policy confirm grants the ask and answers with the side turn's text", async () => {
    cluster = await startCluster({ ask: { a: "confirm" } });
    const b = cluster.node("b");
    const session = await b.ipcClient();
    const link = await cluster.raw("b", "a");
    link.send(askEnvelope());

    const frame = await session.next("ask.in");
    expect(frame.consentRequired).toBe(true);
    // The digest is the contract: it is what a grant is bound to, and it is recomputed here.
    expect(frame.questionSha256).toBe(createHash("sha256").update(QUESTION, "utf8").digest("hex"));
    expect(frame.questionSha256).toBe(createHash("sha256").update(frame.question, "utf8").digest("hex"));

    session.send({ t: "consent", id: frame.id, allow: true });
    session.send({ t: "reply", id: frame.id, ok: true, text: ANSWER });

    const reply = await link.until("ask.reply");
    expect(reply).toMatchObject({ from: "b", to: "a", replyTo: frame.id, ok: true, text: ANSWER });

    // The dialog names the peer, the node and the limit, and carries nothing of the question.
    const { dialogs, logs } = await runExtension(request({ id: frame.id }));
    expect(dialogs).toHaveLength(1);
    const dialog = dialogs[0]!;
    expect(dialog).toContain("a");
    expect(dialog).toContain("a.example");
    expect(dialog).toContain(String(MAX_TOKENS));
    for (const word of QUESTION_WORDS) expect(dialog.toLowerCase()).not.toContain(word.toLowerCase());
    for (const line of [...b.logs, ...logs]) expect(line).not.toContain(QUESTION);
  });

  test("policy confirm refused by the session denies the ask", async () => {
    cluster = await startCluster({ ask: { a: "confirm" } });
    const b = cluster.node("b");
    const session = await b.ipcClient();
    const link = await cluster.raw("b", "a");
    link.send(askEnvelope());

    const frame = await session.next("ask.in");
    session.send({ t: "consent", id: frame.id, allow: false });

    const deny = await link.until("ask.deny");
    expect(deny).toMatchObject({ from: "b", to: "a", replyTo: frame.id });
    expect(deny.error?.code).toBe("consent_denied");
  });

  test("policy deny refuses before anything reaches a session", async () => {
    cluster = await startCluster({ ask: { a: "deny" } });
    const b = cluster.node("b");
    const session = await b.ipcClient();
    const link = await cluster.raw("b", "a");
    link.send(askEnvelope());

    const deny = await link.until("ask.deny");
    expect(deny.error?.code).toBe("consent_denied");
    // The deny is produced by the gate before it pushes anything, so no ask.in can follow it.
    expect(askIn(session)).toEqual([]);
  });

  test("no connected session denies the ask with no_session", async () => {
    cluster = await startCluster({ ask: { a: "allow" } });
    const b = cluster.node("b");
    const link = await cluster.raw("b", "a");
    link.send(askEnvelope());

    const deny = await link.until("ask.deny");
    expect(deny.error?.code).toBe("no_session");
    expect(b.logs.filter((line) => line.includes("ask"))).toEqual([]);
  });

  test("an answer that arrives after the window closed denies the ask with consent_timeout", async () => {
    cluster = await startCluster({ ask: { a: "confirm" } });
    const b = cluster.node("b");
    const session = await b.ipcClient();
    const link = await cluster.raw("b", "a");
    link.send(askEnvelope());

    const frame = await session.next("ask.in");
    cluster.advance(CONSENT_TTL_MS + 1);
    session.send({ t: "consent", id: frame.id, allow: true });

    const deny = await link.until("ask.deny");
    expect(deny).toMatchObject({ from: "b", to: "a", replyTo: frame.id });
    expect(deny.error?.code).toBe("consent_timeout");
  });

  test("a session that stays silent past the consent window is denied with consent_timeout", async () => {
    // The gate's own timer is the real one; the window is shortened instead of the clock moved.
    const gate = new ConsentGate({
      policy: () => "confirm",
      deliver: () => true,
      node: () => "a.example",
      nowMs: () => Date.now(),
      log: () => {},
      consentTimeoutMs: 50,
    });
    const env = askEnvelope();

    const result = await deadline(gate.request(env), "the consent window to close", 1_000);

    expect(result).toEqual({ ok: false, code: "consent_timeout" });
    expect(gate.pending).toBe(0);
  });

  test("a consent answer for an id that was already consumed is refused", async () => {
    cluster = await startCluster({ ask: { a: "confirm" } });
    const b = cluster.node("b");
    const session = await b.ipcClient();
    const link = await cluster.raw("b", "a");
    link.send(askEnvelope());

    const frame = await session.next("ask.in");
    session.send({ t: "consent", id: frame.id, allow: true });
    session.send({ t: "reply", id: frame.id, ok: true, text: ANSWER });
    const reply = await link.until("ask.reply");
    expect(reply).toMatchObject({ replyTo: frame.id, ok: true, text: ANSWER });

    // The grant was spent by the reply; a second answer for the same envelope must not revive it.
    session.send({ t: "consent", id: frame.id, allow: true });
    await cluster.until(
      () => b.logs.some((line) => line.includes(`consent answer refused for ${frame.id}`)),
      1_000,
      "the daemon to refuse the second consent answer",
    );
    expect(askIn(session)).toHaveLength(1);
  });
});
