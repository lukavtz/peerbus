import { describe, expect, test } from "bun:test";
import { MAX_INJECT_PER_TURN, WAKE_BUDGET_PER_HOUR } from "../../../src/protocol/limits.ts";
import { TurnInjector, WakeBudget } from "../../../src/extension/wake.ts";

const HOUR = 3_600_000;

function clock(start = 0): { now: () => number; advance(ms: number): void } {
  let value = start;
  return { now: () => value, advance: (ms) => (value += ms) };
}

describe("WakeBudget", () => {
  test("refuses the wake past the hourly budget for that peer only", () => {
    const time = clock();
    const budget = new WakeBudget(time.now);
    for (let i = 0; i < WAKE_BUDGET_PER_HOUR; i += 1) expect(budget.admit("luxvtz")).toBe(true);
    expect(budget.admit("luxvtz")).toBe(false);
    expect(budget.admit("rea")).toBe(true);
  });

  test("a refused wake is not counted, so it costs nothing once the window slides", () => {
    const time = clock();
    const budget = new WakeBudget(time.now);
    for (let i = 0; i < WAKE_BUDGET_PER_HOUR; i += 1) budget.admit("luxvtz");
    expect(budget.admit("luxvtz")).toBe(false);
    time.advance(HOUR + 1);
    expect(budget.admit("luxvtz")).toBe(true);
  });

  test("wakes older than an hour are forgotten", () => {
    const time = clock();
    const budget = new WakeBudget(time.now);
    for (let i = 0; i < WAKE_BUDGET_PER_HOUR; i += 1) {
      budget.admit("luxvtz");
      time.advance(1);
    }
    time.advance(HOUR - WAKE_BUDGET_PER_HOUR);
    // Exactly an hour after the first wake it has aged out; the other nineteen have not.
    expect(budget.admit("luxvtz")).toBe(true);
    expect(budget.admit("luxvtz")).toBe(false);
  });

  test("the limit is configurable", () => {
    const budget = new WakeBudget(() => 0, 1);
    expect(budget.admit("luxvtz")).toBe(true);
    expect(budget.admit("luxvtz")).toBe(false);
  });

  test("reset clears every peer", () => {
    const budget = new WakeBudget(() => 0, 1);
    budget.admit("luxvtz");
    budget.admit("rea");
    budget.reset();
    expect(budget.admit("luxvtz")).toBe(true);
    expect(budget.admit("rea")).toBe(true);
  });
});

describe("TurnInjector", () => {
  test("caps at MAX_INJECT_PER_TURN until the turn ends", () => {
    const injector = new TurnInjector();
    for (let i = 0; i < MAX_INJECT_PER_TURN; i += 1) expect(injector.take()).toBe(true);
    expect(injector.take()).toBe(false);
    injector.reset();
    expect(injector.take()).toBe(true);
  });

  test("the limit is configurable", () => {
    const injector = new TurnInjector(0);
    expect(injector.take()).toBe(false);
  });
});
