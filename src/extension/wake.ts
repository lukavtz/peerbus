import { MAX_INJECT_PER_TURN, WAKE_BUDGET_PER_HOUR } from "../protocol/limits.ts";

const HOUR_MS = 3_600_000;

/** Rolling `WAKE_BUDGET_PER_HOUR` real wakes per peer; a refused wake degrades to context-only delivery. */
export class WakeBudget {
  readonly #nowMs: () => number;
  readonly #limit: number;
  readonly #wakes = new Map<string, number[]>();

  constructor(nowMs: () => number, limit: number = WAKE_BUDGET_PER_HOUR) {
    this.#nowMs = nowMs;
    this.#limit = limit;
  }

  admit(peerId: string): boolean {
    const now = this.#nowMs();
    const times = this.#wakes.get(peerId) ?? [];
    while (times.length > 0 && times[0]! <= now - HOUR_MS) times.shift();
    this.#wakes.set(peerId, times);
    if (times.length >= this.#limit) return false;
    times.push(now);
    return true;
  }

  reset(): void {
    this.#wakes.clear();
  }
}

/** At most `limit` injections per turn; what does not fit waits for the next turn. */
export class TurnInjector {
  readonly #limit: number;
  #left: number;

  constructor(limit: number = MAX_INJECT_PER_TURN) {
    this.#limit = limit;
    this.#left = limit;
  }

  take(): boolean {
    if (this.#left === 0) return false;
    this.#left -= 1;
    return true;
  }

  reset(): void {
    this.#left = this.#limit;
  }
}
