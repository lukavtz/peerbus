import { createHash } from "node:crypto";
import type { Envelope } from "../protocol/envelope.ts";
import type { PeerBusCode } from "../protocol/errors.ts";
import { CONSENT_TIMEOUT_MS, CONSENT_TTL_MS } from "../protocol/limits.ts";
import type { AskInFrame } from "../shared/ipc.ts";

export type AskPolicy = "allow" | "confirm" | "deny";
export type ConsentResult = { ok: true; text: string } | { ok: false; code: PeerBusCode };

export interface ConsentDeps {
  policy: (peerId: string) => AskPolicy;
  /** Pushes `ask.in` to the routed session; false when no session is connected. */
  deliver: (frame: AskInFrame) => boolean;
  node: (peerId: string) => string;
  nowMs: () => number;
  log: (message: string) => void;
  consentTimeoutMs?: number;
  ttlMs?: number;
}

interface Grant {
  readonly id: string;
  readonly peerId: string;
  readonly questionSha256: string;
  expiresAt: number;
  readonly resolve: (result: ConsentResult) => void;
  confirmed: boolean;
  timer: ReturnType<typeof setTimeout>;
}

/**
 * One grant per envelope, bound to the peer, the question digest and an expiry, and removed by
 * whichever of answer, reply or timer comes first — so a grant can never be spent twice.
 */
export class ConsentGate {
  readonly #deps: ConsentDeps;
  readonly #grants = new Map<string, Grant>();

  constructor(deps: ConsentDeps) {
    this.#deps = deps;
  }

  get pending(): number {
    return this.#grants.size;
  }

  request(env: Envelope): Promise<ConsentResult> {
    const policy = this.#deps.policy(env.from);
    if (policy === "deny") return Promise.resolve({ ok: false, code: "consent_denied" });

    const question = env.text ?? "";
    const questionSha256 = createHash("sha256").update(question, "utf8").digest("hex");
    const frame: AskInFrame = {
      t: "ask.in",
      id: env.id,
      from: env.from,
      node: this.#deps.node(env.from),
      maxTokens: env.ask?.maxTokens ?? 0,
      consentRequired: policy === "confirm",
      questionSha256,
      question,
    };
    if (env.agent !== undefined) frame.agent = env.agent;
    if (!this.#deps.deliver(frame)) return Promise.resolve({ ok: false, code: "no_session" });

    const { promise, resolve } = Promise.withResolvers<ConsentResult>();
    const ttlMs = this.#deps.ttlMs ?? CONSENT_TTL_MS;
    const confirmed = policy === "allow";
    const grant: Grant = {
      id: env.id,
      peerId: env.from,
      questionSha256,
      expiresAt: this.#deps.nowMs() + ttlMs,
      resolve,
      confirmed,
      // The user's window is the consent timeout; the side turn that follows gets the TTL.
      timer: setTimeout(
        () => this.#end(grant, { ok: false, code: confirmed ? "timeout" : "consent_timeout" }),
        confirmed ? ttlMs : (this.#deps.consentTimeoutMs ?? CONSENT_TIMEOUT_MS),
      ),
    };
    this.#grants.set(env.id, grant);
    return promise;
  }

  /** The user's answer to `ask.in`; false when the grant is unknown, already consumed or expired. */
  answer(id: string, allow: boolean): boolean {
    const grant = this.#live(id);
    if (grant === undefined) return false;
    this.#deps.log(`consent ${allow ? "granted" : "refused"} for ${id} from ${grant.peerId} (${grant.questionSha256.slice(0, 12)})`);
    if (!allow) {
      this.#end(grant, { ok: false, code: "consent_denied" });
      return true;
    }
    if (grant.confirmed) return false;
    grant.confirmed = true;
    grant.expiresAt = this.#deps.nowMs() + (this.#deps.ttlMs ?? CONSENT_TTL_MS);
    clearTimeout(grant.timer);
    grant.timer = setTimeout(() => this.#end(grant, { ok: false, code: "timeout" }), this.#deps.ttlMs ?? CONSENT_TTL_MS);
    return true;
  }

  /** The extension finished the side turn; the grant is spent with it. */
  settle(id: string, result: ConsentResult): boolean {
    const grant = this.#live(id);
    if (grant === undefined || !grant.confirmed) return false;
    this.#end(grant, result);
    return true;
  }

  #live(id: string): Grant | undefined {
    const grant = this.#grants.get(id);
    if (grant === undefined) return undefined;
    if (this.#deps.nowMs() <= grant.expiresAt) return grant;
    // Before the user's answer the wait is the consent window; afterwards it is the side turn.
    this.#end(grant, { ok: false, code: grant.confirmed ? "timeout" : "consent_timeout" });
    return undefined;
  }

  #end(grant: Grant, result: ConsentResult): void {
    if (!this.#grants.delete(grant.id)) return;
    clearTimeout(grant.timer);
    grant.resolve(result);
  }
}
