import { describe, expect, test } from "bun:test";
import { ConsentGate, type ConsentResult } from "../../../src/daemon/consent.ts";
import type { Envelope } from "../../../src/protocol/envelope.ts";
import type { AskInFrame } from "../../../src/shared/ipc.ts";

function askEnvelope(id: string, text = "what is the port?"): Envelope {
  return {
    id,
    kind: "ask",
    from: "rea",
    to: "luxvtz",
    hop: 0,
    text,
    ask: { maxTokens: 512, maxContextBytes: 1_048_576, timeoutMs: 60_000 },
  };
}

interface Harness {
  gate: ConsentGate;
  pushed: AskInFrame[];
  logs: string[];
  connected: boolean;
  now: number;
}

function harness(policy: "allow" | "confirm" | "deny", overrides: { connected?: boolean; consentTimeoutMs?: number; ttlMs?: number } = {}): Harness {
  const state: Harness = { gate: undefined as unknown as ConsentGate, pushed: [], logs: [], connected: overrides.connected ?? true, now: 1_000 };
  state.gate = new ConsentGate({
    policy: () => policy,
    deliver: (frame) => {
      if (!state.connected) return false;
      state.pushed.push(frame);
      return true;
    },
    node: () => "rea.tail1234.ts.net",
    nowMs: () => state.now,
    log: (message) => state.logs.push(message),
    ...(overrides.consentTimeoutMs === undefined ? {} : { consentTimeoutMs: overrides.consentTimeoutMs }),
    ...(overrides.ttlMs === undefined ? {} : { ttlMs: overrides.ttlMs }),
  });
  return state;
}

describe("ConsentGate", () => {
  test("policy allow asks nobody and waits for the side-turn reply", async () => {
    const h = harness("allow");
    const pending = h.gate.request(askEnvelope("a1"));
    expect(h.pushed).toHaveLength(1);
    expect(h.pushed[0]).toMatchObject({
      t: "ask.in",
      id: "a1",
      from: "rea",
      node: "rea.tail1234.ts.net",
      maxTokens: 512,
      consentRequired: false,
    });
    expect(h.pushed[0]?.questionSha256).toMatch(/^[0-9a-f]{64}$/);
    // The question travels so the session can run the side turn; the audit line never carries it.
    expect(h.pushed[0]?.question).toBe("what is the port?");
    expect(h.logs).toHaveLength(0);
    expect(h.gate.pending).toBe(1);

    // The reply is what settles an `allow` grant; a refusal still wins if one arrives.
    expect(h.gate.settle("a1", { ok: true, text: "9737" })).toBe(true);
    await expect(pending).resolves.toEqual({ ok: true, text: "9737" });
    expect(h.gate.pending).toBe(0);
  });

  test("policy confirm waits for consent, then for the reply", async () => {
    const h = harness("confirm");
    const pending = h.gate.request(askEnvelope("a2"));
    expect(h.pushed[0]?.consentRequired).toBe(true);
    // The side turn must not start before the user answered.
    expect(h.gate.settle("a2", { ok: true, text: "early" })).toBe(false);
    expect(h.gate.answer("a2", true)).toBe(true);
    expect(h.gate.answer("a2", true)).toBe(false);
    expect(h.gate.settle("a2", { ok: true, text: "9737" })).toBe(true);
    await expect(pending).resolves.toEqual({ ok: true, text: "9737" });
    expect(h.logs[0]).toContain("consent granted for a2 from rea");
    expect(h.logs[0]).not.toContain("what is the port?");
  });

  test("a refused confirmation is consent_denied and the grant is spent", async () => {
    const h = harness("confirm");
    const pending = h.gate.request(askEnvelope("a3"));
    expect(h.gate.answer("a3", false)).toBe(true);
    await expect(pending).resolves.toEqual({ ok: false, code: "consent_denied" });
    expect(h.gate.answer("a3", true)).toBe(false);
    expect(h.gate.settle("a3", { ok: true, text: "late" })).toBe(false);
    expect(h.logs[0]).toContain("consent refused for a3");
  });

  test("policy deny refuses without asking anyone", async () => {
    const h = harness("deny");
    await expect(h.gate.request(askEnvelope("a4"))).resolves.toEqual({ ok: false, code: "consent_denied" });
    expect(h.pushed).toHaveLength(0);
    expect(h.gate.pending).toBe(0);
  });

  test("no connected session is no_session", async () => {
    const h = harness("allow", { connected: false });
    await expect(h.gate.request(askEnvelope("a5"))).resolves.toEqual({ ok: false, code: "no_session" });
    expect(h.pushed).toHaveLength(0);
  });

  test("silence is consent_timeout", async () => {
    const h = harness("confirm", { consentTimeoutMs: 10 });
    await expect(h.gate.request(askEnvelope("a6"))).resolves.toEqual({ ok: false, code: "consent_timeout" });
    expect(h.gate.pending).toBe(0);
    expect(h.gate.answer("a6", true)).toBe(false);
  });

  test("an expired grant is refused", async () => {
    const h = harness("confirm", { ttlMs: 5 });
    const pending = h.gate.request(askEnvelope("a7"));
    h.now += 6;
    expect(h.gate.answer("a7", true)).toBe(false);
    await expect(pending).resolves.toEqual({ ok: false, code: "consent_timeout" });

    const allowed = harness("allow", { ttlMs: 5 });
    const waiting = allowed.gate.request(askEnvelope("a8"));
    allowed.now += 6;
    expect(allowed.gate.settle("a8", { ok: true, text: "late" })).toBe(false);
    await expect(waiting).resolves.toEqual({ ok: false, code: "timeout" });
  });

  test("a confirmed grant that never gets a reply times out", async () => {
    const h = harness("confirm", { ttlMs: 10 });
    const pending = h.gate.request(askEnvelope("a9"));
    expect(h.gate.answer("a9", true)).toBe(true);
    await expect(pending).resolves.toEqual({ ok: false, code: "timeout" });
    expect(h.gate.settle("a9", { ok: true, text: "late" })).toBe(false);
  });

  test("a refusal to an allow grant still denies", async () => {
    const h = harness("allow");
    const pending = h.gate.request(askEnvelope("b0"));
    expect(h.gate.answer("b0", false)).toBe(true);
    await expect(pending).resolves.toEqual({ ok: false, code: "consent_denied" });
  });

  test("a settled grant cannot be reused, and unknown ids are refused", async () => {
    const h = harness("allow");
    const first: Promise<ConsentResult> = h.gate.request(askEnvelope("b1"));
    expect(h.gate.settle("b1", { ok: true, text: "once" })).toBe(true);
    await expect(first).resolves.toEqual({ ok: true, text: "once" });
    expect(h.gate.settle("b1", { ok: true, text: "twice" })).toBe(false);
    expect(h.gate.answer("b1", true)).toBe(false);
    expect(h.gate.answer("never", true)).toBe(false);
    expect(h.gate.settle("never", { ok: true, text: "x" })).toBe(false);
    expect(h.gate.pending).toBe(0);
  });

  test("an envelope without ask limits or text still produces a well-formed frame", async () => {
    const h = harness("allow");
    const env: Envelope = { id: "c1", kind: "ask", from: "rea", to: "luxvtz", agent: "worker", hop: 0 };
    const pending = h.gate.request(env);
    expect(h.pushed[0]).toMatchObject({ id: "c1", agent: "worker", maxTokens: 0, question: "" });
    expect(h.pushed[0]?.questionSha256).toBe("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    expect(h.gate.settle("c1", { ok: false, code: "internal" })).toBe(true);
    await expect(pending).resolves.toEqual({ ok: false, code: "internal" });
  });
});
