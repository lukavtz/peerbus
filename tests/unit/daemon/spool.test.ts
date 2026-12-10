import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Dedup, appendDurable } from "../../../src/daemon/dedup.ts";
import { Spool } from "../../../src/daemon/spool.ts";
import type { Envelope } from "../../../src/protocol/envelope.ts";
import { PeerBusError } from "../../../src/protocol/errors.ts";
import { SPOOL_COMPACT_BYTES } from "../../../src/protocol/limits.ts";

let root = "";

const inboxPath = (): string => join(root, "spool", "inbox.jsonl");
const deliveredPath = (): string => join(root, "spool", "delivered.jsonl");
const seenPath = (): string => join(root, "spool", "seen.jsonl");

async function inboxLines(): Promise<string[]> {
  return (await readFile(inboxPath(), "utf8")).split("\n").filter((line) => line.length > 0);
}

async function seenLines(): Promise<string[]> {
  return (await readFile(seenPath(), "utf8")).split("\n").filter((line) => line.length > 0);
}

function envelope(id: string): Envelope {
  return { id, kind: "say", from: "luxvtz", to: "rea", agent: "main", text: `hi ${id}`, hop: 0 };
}

async function openDedup(): Promise<Dedup> {
  const dedup = new Dedup(root);
  await dedup.load(0);
  return dedup;
}

async function openSpool(limits?: ConstructorParameters<typeof Spool>[2]): Promise<Spool> {
  return new Spool(root, await openDedup(), limits);
}

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), "peerbus-spool-"));
  await mkdir(join(root, "spool"), { recursive: true });
});
afterEach(async () => {
  await rm(root, { recursive: true, force: true });
});

describe("Spool", () => {
  test("an appended envelope is undelivered and scanned once", async () => {
    const spool = await openSpool();
    const env = envelope("a");

    expect(await spool.append(env, 1_000)).toEqual({ duplicate: false });
    expect(await spool.undelivered(10)).toEqual({ items: [env], scanned: 1, truncated: false });
  });

  test("a repeated envelope is a duplicate and leaves one inbox line", async () => {
    const spool = await openSpool();
    await spool.append(envelope("a"), 1_000);

    expect(await spool.append(envelope("a"), 2_000)).toEqual({ duplicate: true });

    expect(await inboxLines()).toHaveLength(1);
    const { items, scanned } = await spool.undelivered(10);
    expect(items).toHaveLength(1);
    expect(scanned).toBe(1);
  });

  test("three concurrent appends of one envelope store it once", async () => {
    const spool = await openSpool();
    const env = envelope("a");

    const results = await Promise.all([spool.append(env, 1_000), spool.append(env, 1_000), spool.append(env, 1_000)]);

    expect(results.filter((result) => !result.duplicate)).toHaveLength(1);
    expect(results.filter((result) => result.duplicate)).toHaveLength(2);
    expect(await inboxLines()).toHaveLength(1);
    expect(await seenLines()).toHaveLength(1);

    const fresh = await openSpool();
    expect(await fresh.undelivered(10)).toEqual({ items: [env], scanned: 1, truncated: false });
  });

  test("a concurrent append is not answered duplicate while the first one is in flight", async () => {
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
    await dedup.load(0);
    const spool = new Spool(root, dedup);
    const env = envelope("a");

    const first = spool.append(env, 1_000);
    let settled = false;
    const second = spool.append(env, 1_000).then((result) => {
      settled = true;
      return result;
    });
    await Promise.resolve();
    expect(settled).toBe(false);
    expect(await inboxLines()).toHaveLength(0);
    gate.resolve();

    await expect(first).rejects.toThrow("disk full");
    expect(await second).toEqual({ duplicate: false });
    expect(await inboxLines()).toHaveLength(1);
    expect(await spool.undelivered(10)).toEqual({ items: [env], scanned: 1, truncated: false });
  });

  test("a concurrent append of an id the first one stores is a duplicate", async () => {
    const gate = Promise.withResolvers<void>();
    const dedup = new Dedup(root, {
      write: async (path, data) => {
        await gate.promise;
        await appendDurable(path, data);
      },
    });
    await dedup.load(0);
    const spool = new Spool(root, dedup);
    const env = envelope("a");

    const first = spool.append(env, 1_000);
    let settled = false;
    const second = spool.append(env, 1_000).then((result) => {
      settled = true;
      return result;
    });
    await Promise.resolve();
    expect(settled).toBe(false);
    gate.resolve();

    expect(await first).toEqual({ duplicate: false });
    expect(await second).toEqual({ duplicate: true });
    expect(await inboxLines()).toHaveLength(1);
    expect(await seenLines()).toHaveLength(1);
  });

  test("an id seen with nothing stored is stored by the next append", async () => {
    await writeFile(seenPath(), `${JSON.stringify({ id: "orphan", kind: "inbox", receivedAt: 1 })}\n`);
    const spool = await openSpool();
    const env = envelope("orphan");

    expect(await spool.append(env, 2_000)).toEqual({ duplicate: false });

    expect(await inboxLines()).toEqual([JSON.stringify({ id: "orphan", receivedAt: 2_000, envelope: env })]);
    expect(await spool.undelivered(10)).toEqual({ items: [env], scanned: 1, truncated: false });
    expect(await seenLines()).toEqual([
      JSON.stringify({ id: "orphan", kind: "inbox", receivedAt: 1 }),
      JSON.stringify({ id: "orphan", released: true }),
      JSON.stringify({ id: "orphan", kind: "say", receivedAt: 2_000 }),
    ]);
  });

  test("an id whose envelope was compacted away keeps its dedup entry through a delivery receipt", async () => {
    await writeFile(seenPath(), `${JSON.stringify({ id: "gone", kind: "say", receivedAt: 1 })}\n`);
    await writeFile(deliveredPath(), `${JSON.stringify({ id: "gone", deliveredAt: 2, sessionId: "s" })}\n`);
    const spool = await openSpool();

    expect(await spool.append(envelope("gone"), 3_000)).toEqual({ duplicate: true });

    expect(await inboxLines()).toHaveLength(0);
  });

  test("a journal line repeated by a crash is delivered once and both lines are scanned", async () => {
    const line = JSON.stringify({ id: "a", receivedAt: 1, envelope: envelope("a") });
    await writeFile(inboxPath(), `${line}\n${line}\n`);
    const spool = await openSpool();

    expect(await spool.undelivered(10)).toEqual({ items: [envelope("a")], scanned: 2, truncated: false });
    expect(await spool.append(envelope("a"), 2_000)).toEqual({ duplicate: true });
  });

  test("a failed inbox write releases the id so a retry is stored", async () => {
    const spool = await openSpool();
    await spool.undelivered(10);
    await chmod(inboxPath(), 0o400);

    await expect(spool.append(envelope("a"), 1_000)).rejects.toThrow();

    expect(await seenLines()).toEqual([
      JSON.stringify({ id: "a", kind: "say", receivedAt: 1_000 }),
      JSON.stringify({ id: "a", released: true }),
    ]);
    expect(await inboxLines()).toHaveLength(0);
    expect((await openDedup()).has("a")).toBe(false);

    await chmod(inboxPath(), 0o600);
    expect(await spool.append(envelope("a"), 2_000)).toEqual({ duplicate: false });
    expect(await inboxLines()).toHaveLength(1);
  });

  test("markDelivered removes the envelope from undelivered but keeps it scanned", async () => {
    const spool = await openSpool();
    await spool.append(envelope("a"), 1_000);
    await spool.append(envelope("b"), 2_000);

    await spool.markDelivered(["a"], "session-1", 3_000);

    expect(await spool.undelivered(10)).toEqual({ items: [envelope("b")], scanned: 2, truncated: false });
    expect(await readFile(deliveredPath(), "utf8")).toBe(
      `${JSON.stringify({ id: "a", deliveredAt: 3_000, sessionId: "session-1" })}\n`,
    );
    expect(await spool.find("a")).toEqual(envelope("a"));
  });

  test("markDelivered of an unknown id changes nothing", async () => {
    const spool = await openSpool();
    await spool.append(envelope("a"), 1_000);

    await spool.markDelivered(["missing"], "session-1", 2_000);

    expect(await spool.undelivered(10)).toEqual({ items: [envelope("a")], scanned: 1, truncated: false });
  });

  test("undelivered answers from the index, not from a fresh read of the journal", async () => {
    const spool = await openSpool();
    await spool.append(envelope("a"), 1_000);
    await spool.append(envelope("b"), 2_000);
    await spool.markDelivered(["a"], "session-1", 3_000);
    await writeFile(deliveredPath(), "");

    expect(await spool.undelivered(10)).toEqual({ items: [envelope("b")], scanned: 2, truncated: false });
  });

  test("find answers with the envelope or undefined", async () => {
    const spool = await openSpool();
    await spool.append(envelope("a"), 1_000);

    expect(await spool.find("a")).toEqual(envelope("a"));
    expect(await spool.find("missing")).toBeUndefined();
  });

  test("a new instance over the same root rebuilds the index from disk", async () => {
    const first = await openSpool();
    await first.append(envelope("a"), 1_000);
    await first.append(envelope("b"), 2_000);
    await first.markDelivered(["a"], "session-1", 3_000);
    const expected = await first.undelivered(10);

    const second = await openSpool();

    expect(await second.undelivered(10)).toEqual(expected);
    expect(expected).toEqual({ items: [envelope("b")], scanned: 2, truncated: false });
    expect(await second.find("a")).toEqual(envelope("a"));
    expect(await second.append(envelope("a"), 4_000)).toEqual({ duplicate: true });
  });

  test("undelivered reports truncation when limit is below the match count", async () => {
    const spool = await openSpool();
    await spool.append(envelope("a"), 1_000);
    await spool.append(envelope("b"), 2_000);

    expect(await spool.undelivered(1)).toEqual({ items: [envelope("a")], scanned: 2, truncated: true });
    expect(await spool.undelivered(2)).toEqual({
      items: [envelope("a"), envelope("b")],
      scanned: 2,
      truncated: false,
    });
  });

  test("a malformed inbox line does not hide the valid ones", async () => {
    await writeFile(
      inboxPath(),
      [
        JSON.stringify({ id: "a", receivedAt: 1, envelope: envelope("a") }),
        "not json",
        JSON.stringify({ id: 5, receivedAt: 2, envelope: envelope("x") }),
        JSON.stringify({ id: "y", receivedAt: "2", envelope: envelope("y") }),
        JSON.stringify({ id: "z", receivedAt: 2, envelope: null }),
        JSON.stringify({ id: "b", receivedAt: 3, envelope: envelope("b") }),
      ].join("\n") + "\n",
    );
    const spool = await openSpool();

    expect(await spool.undelivered(10)).toEqual({
      items: [envelope("a"), envelope("b")],
      scanned: 6,
      truncated: false,
    });
    expect(await spool.find("b")).toEqual(envelope("b"));
  });

  test("a malformed delivered line does not hide the valid receipts", async () => {
    await writeFile(
      inboxPath(),
      [envelope("a"), envelope("b")]
        .map((env, index) => JSON.stringify({ id: env.id, receivedAt: index, envelope: env }))
        .join("\n") + "\n",
    );
    await writeFile(deliveredPath(), `broken\n${JSON.stringify({ id: "a", deliveredAt: 3, sessionId: "s" })}\n`);
    const spool = await openSpool();

    expect(await spool.undelivered(10)).toEqual({ items: [envelope("b")], scanned: 2, truncated: false });
  });

  test("spool_full when undelivered reaches the limit", async () => {
    const spool = await openSpool({ maxUndelivered: 2 });
    await spool.append(envelope("a"), 1_000);
    await spool.append(envelope("b"), 2_000);

    const failure = spool.append(envelope("c"), 3_000);
    await expect(failure).rejects.toBeInstanceOf(PeerBusError);
    await expect(failure).rejects.toMatchObject({ code: "spool_full" });

    expect(await inboxLines()).toHaveLength(2);
  });

  test("a rejected append does not burn the dedup id", async () => {
    const dedup = await openDedup();
    const full = new Spool(root, dedup, { maxUndelivered: 1 });
    await full.append(envelope("a"), 1_000);

    await expect(full.append(envelope("b"), 2_000)).rejects.toMatchObject({ code: "spool_full" });

    expect(dedup.has("b")).toBe(false);
    expect(await readFile(join(root, "spool", "seen.jsonl"), "utf8")).not.toContain('"b"');

    const roomy = new Spool(root, dedup, { maxUndelivered: 2 });
    expect(await roomy.append(envelope("b"), 3_000)).toEqual({ duplicate: false });
    expect(await roomy.undelivered(10)).toEqual({
      items: [envelope("a"), envelope("b")],
      scanned: 2,
      truncated: false,
    });
  });

  test("the undelivered limit is still enforced after a restart", async () => {
    const first = await openSpool({ maxUndelivered: 1 });
    await first.append(envelope("a"), 1_000);

    const second = await openSpool({ maxUndelivered: 1 });
    await expect(second.append(envelope("b"), 2_000)).rejects.toMatchObject({ code: "spool_full" });
  });

  test("spool_full when the spool directory exceeds the byte limit", async () => {
    const spool = await openSpool({ maxBytes: 64 });
    await spool.append(envelope("a"), 1_000);

    await expect(spool.append(envelope("b"), 2_000)).rejects.toMatchObject({ code: "spool_full" });
    expect(await inboxLines()).toHaveLength(1);
  });

  test("compact does nothing below the threshold", async () => {
    const spool = await openSpool();
    await spool.append(envelope("a"), 1_000);

    expect(await spool.compact(2_000)).toBe(false);
    expect(await inboxLines()).toHaveLength(1);
    expect(await spool.undelivered(10)).toEqual({ items: [envelope("a")], scanned: 1, truncated: false });
  });

  test("compact keeps undelivered mail and the newest 1000 delivered lines", async () => {
    const delivered = Array.from({ length: 1_001 }, (_, index) => `d${index}`);
    // one padded record crosses the threshold without writing 8 MiB per line
    const padding = "x".repeat(SPOOL_COMPACT_BYTES);
    await writeFile(
      inboxPath(),
      [...delivered, "u1", "u2"]
        .map((id, index) =>
          JSON.stringify({ id, receivedAt: index, envelope: envelope(id), ...(id === "d1000" ? { padding } : {}) }),
        )
        .join("\n") + "\n",
    );
    await writeFile(
      deliveredPath(),
      delivered.map((id, index) => JSON.stringify({ id, deliveredAt: index, sessionId: "s" })).join("\n") + "\n",
    );
    expect((await stat(inboxPath())).size).toBeGreaterThan(SPOOL_COMPACT_BYTES);
    const spool = await openSpool();

    expect(await spool.compact(3_000)).toBe(true);

    const ids = (await inboxLines()).map((line) => JSON.parse(line).id as string);
    expect(ids).toHaveLength(1_002);
    expect(ids.slice(0, 2)).toEqual(["u1", "u2"]);
    expect(ids.slice(2)).toEqual(delivered.slice(1));
    expect(await spool.undelivered(10)).toEqual({
      items: [envelope("u1"), envelope("u2")],
      scanned: 1_002,
      truncated: false,
    });
    expect(await spool.find("d0")).toBeUndefined();
    expect(await spool.find("d1")).toEqual(envelope("d1"));
  });

  test("compact follows the compactBytes seam", async () => {
    const delivered = Array.from({ length: 1_001 }, (_, index) => `d${index}`);
    await writeFile(
      inboxPath(),
      [...delivered, "u1", "u2"]
        .map((id, index) => JSON.stringify({ id, receivedAt: index, envelope: envelope(id) }))
        .join("\n") + "\n",
    );
    await writeFile(
      deliveredPath(),
      delivered.map((id, index) => JSON.stringify({ id, deliveredAt: index, sessionId: "s" })).join("\n") + "\n",
    );
    const size = (await stat(inboxPath())).size;
    expect(size).toBeGreaterThan(65_536);
    const spool = await openSpool({ compactBytes: 65_536 });

    expect(await spool.compact(3_000)).toBe(true);

    const ids = (await inboxLines()).map((line) => JSON.parse(line).id as string);
    expect(ids).toHaveLength(1_002);
    expect(ids.slice(0, 2)).toEqual(["u1", "u2"]);
    expect(ids.slice(2)).toEqual(delivered.slice(1));
    expect(await spool.undelivered(10)).toEqual({
      items: [envelope("u1"), envelope("u2")],
      scanned: 1_002,
      truncated: false,
    });
    expect(await spool.find("d0")).toBeUndefined();
  });

  test("compact stays below a compactBytes threshold above the journal size", async () => {
    const spool = await openSpool({ compactBytes: 65_536 });
    await spool.append(envelope("a"), 1_000);

    expect(await spool.compact(2_000)).toBe(false);
    expect(await inboxLines()).toHaveLength(1);
  });

  test("compact drops malformed lines", async () => {
    const padding = "x".repeat(SPOOL_COMPACT_BYTES);
    await writeFile(
      inboxPath(),
      `${JSON.stringify({ id: "a", receivedAt: 1, envelope: envelope("a"), padding })}\nbroken\n`,
    );
    const spool = await openSpool();

    expect(await spool.compact(2_000)).toBe(true);
    expect(await inboxLines()).toHaveLength(1);
    expect(await spool.undelivered(10)).toEqual({ items: [envelope("a")], scanned: 1, truncated: false });
  });
});
