import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Dedup, appendDurable } from "../../../src/daemon/dedup.ts";

let root = "";

const seenPath = (): string => join(root, "spool", "seen.jsonl");

async function seenLines(): Promise<string[]> {
  return (await readFile(seenPath(), "utf8")).split("\n").filter((line) => line.length > 0);
}

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), "peerbus-dedup-"));
});

afterEach(async () => {
  await rm(root, { recursive: true, force: true });
});

describe("Dedup", () => {
  test("remembers an id only after the line reached the disk", async () => {
    const dedup = new Dedup(root);
    expect(dedup.has("a")).toBe(false);
    expect(dedup.size).toBe(0);

    expect(await dedup.append("a", "say", 1_000)).toBe(true);

    expect(dedup.has("a")).toBe(true);
    expect(dedup.size).toBe(1);
    expect(await seenLines()).toEqual([JSON.stringify({ id: "a", kind: "say", receivedAt: 1_000 })]);
  });

  test("a known id is rejected without a second line", async () => {
    const dedup = new Dedup(root);
    await dedup.append("a", "say", 1_000);

    expect(await dedup.append("a", "inbox", 2_000)).toBe(false);

    expect(await seenLines()).toHaveLength(1);
    expect(dedup.size).toBe(1);
  });

  test("three concurrent appends of one id write one line", async () => {
    const dedup = new Dedup(root);

    const results = await Promise.all([
      dedup.append("same-id", "say", 1_000),
      dedup.append("same-id", "say", 1_000),
      dedup.append("same-id", "say", 1_000),
    ]);

    expect(results.filter((stored) => stored)).toHaveLength(1);
    expect(results.filter((stored) => !stored)).toHaveLength(2);
    expect(await seenLines()).toEqual([JSON.stringify({ id: "same-id", kind: "say", receivedAt: 1_000 })]);
    expect(dedup.size).toBe(1);
  });

  test("a claim in flight is not seen, and a concurrent append mirrors the winner", async () => {
    const gate = Promise.withResolvers<void>();
    const dedup = new Dedup(root, {
      write: async (path, data) => {
        await gate.promise;
        await appendDurable(path, data);
      },
    });

    const first = dedup.append("x", "say", 1_000);
    let settled = false;
    const second = dedup.append("x", "say", 1_000).then((stored) => {
      settled = true;
      return stored;
    });
    await Promise.resolve();

    expect(dedup.has("x")).toBe(false);
    expect(settled).toBe(false);
    gate.resolve();

    expect(await first).toBe(true);
    expect(await second).toBe(false);
    expect(dedup.has("x")).toBe(true);
    expect(await seenLines()).toEqual([JSON.stringify({ id: "x", kind: "say", receivedAt: 1_000 })]);
  });

  test("a waiter takes its own turn when the winner's write failed", async () => {
    const gate = Promise.withResolvers<void>();
    let attempts = 0;
    const dedup = new Dedup(root, {
      write: async (path, data) => {
        attempts += 1;
        if (attempts === 1) {
          await gate.promise;
          throw new Error("disk full");
        }
        await appendDurable(path, data);
      },
    });

    const first = dedup.append("x", "say", 1_000);
    const second = dedup.append("x", "say", 1_000);
    gate.resolve();

    await expect(first).rejects.toThrow("disk full");
    expect(await second).toBe(true);
    expect(dedup.has("x")).toBe(true);
    expect(await seenLines()).toEqual([JSON.stringify({ id: "x", kind: "say", receivedAt: 1_000 })]);
  });

  test("a rejected durable write releases the reservation", async () => {
    const dedup = new Dedup(root, {
      write: () => Promise.reject(new Error("disk")),
    });

    await expect(dedup.append("a", "say", 1_000)).rejects.toThrow("disk");
    expect(dedup.has("a")).toBe(false);

    const healed = new Dedup(root);
    expect(await healed.append("a", "say", 2_000)).toBe(true);
    expect(await seenLines()).toEqual([JSON.stringify({ id: "a", kind: "say", receivedAt: 2_000 })]);
  });

  test("the id is fsynced before append resolves", async () => {
    let durable = false;
    const dedup = new Dedup(root, {
      write: async (path, data) => {
        await appendDurable(path, data);
        durable = true;
      },
    });

    const pending = dedup.append("a", "say", 1_000);
    expect(durable).toBe(false);
    await pending;
    expect(durable).toBe(true);
    expect(await seenLines()).toHaveLength(1);
  });

  test("a fresh instance recovers ids from disk", async () => {
    const first = new Dedup(root);
    await first.append("a", "say", 1_000);
    await first.append("b", "inbox", 2_000);

    const second = new Dedup(root);
    expect(second.has("a")).toBe(false);
    await second.load(2_000);

    expect(second.has("a")).toBe(true);
    expect(second.has("b")).toBe(true);
    expect(second.size).toBe(2);
    expect(second.malformed).toBe(0);
    expect(await second.append("a", "say", 3_000)).toBe(false);
  });

  test("entries older than the TTL are forgotten on load", async () => {
    const writer = new Dedup(root);
    await writer.append("old", "say", 0);
    await writer.append("fresh", "say", 1_000);

    const reader = new Dedup(root, { ttlMs: 500 });
    await reader.load(1_200);

    expect(reader.has("old")).toBe(false);
    expect(reader.has("fresh")).toBe(true);
    expect(reader.size).toBe(1);
  });

  test("the default TTL keeps a recent id", async () => {
    const writer = new Dedup(root);
    await writer.append("a", "say", 0);

    const reader = new Dedup(root);
    await reader.load(1_000);

    expect(reader.has("a")).toBe(true);
  });

  test("DEDUP_MAX evicts the oldest id on append", async () => {
    const dedup = new Dedup(root, { max: 2 });
    await dedup.append("a", "say", 1);
    await dedup.append("b", "say", 2);
    await dedup.append("c", "say", 3);

    expect(dedup.has("a")).toBe(false);
    expect(dedup.has("b")).toBe(true);
    expect(dedup.has("c")).toBe(true);
    expect(dedup.size).toBe(2);
  });

  test("DEDUP_MAX keeps the newest ids on load", async () => {
    const dedup = new Dedup(root, { max: 2 });
    await writeFile(
      seenPath(),
      `${JSON.stringify({ id: "a", kind: "say", receivedAt: 1 })}\n` +
        `${JSON.stringify({ id: "b", kind: "say", receivedAt: 3 })}\n` +
        `${JSON.stringify({ id: "c", kind: "say", receivedAt: 2 })}\n`,
    );

    await dedup.load(10);

    expect(dedup.has("a")).toBe(false);
    expect(dedup.has("b")).toBe(true);
    expect(dedup.has("c")).toBe(true);
    expect(dedup.size).toBe(2);
  });

  test("malformed lines are skipped, counted, and the rest still load", async () => {
    const dedup = new Dedup(root);
    await writeFile(
      seenPath(),
      [
        JSON.stringify({ id: "good", kind: "say", receivedAt: 1 }),
        "not json",
        "null",
        "5",
        JSON.stringify({ id: 7, kind: "say", receivedAt: 1 }),
        JSON.stringify({ id: "x", kind: "say", receivedAt: "1" }),
        '{"id":"inf","kind":"say","receivedAt":1e999}',
        JSON.stringify({ id: "good2", kind: "say", receivedAt: 2 }),
      ].join("\n"),
    );

    await dedup.load(10);

    expect(dedup.malformed).toBe(6);
    expect(dedup.has("good")).toBe(true);
    expect(dedup.has("good2")).toBe(true);
    expect(dedup.size).toBe(2);
  });
});
