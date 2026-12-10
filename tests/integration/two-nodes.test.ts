import { afterEach, describe, expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { deriveKey } from "../../src/daemon/auth.ts";
import type { Envelope } from "../../src/protocol/envelope.ts";
import { encodeFrame } from "../../src/protocol/frame.ts";
import { deadline, startCluster, type Cluster } from "./helpers/nodes.ts";

let cluster: Cluster | undefined;

afterEach(async () => {
  await cluster?.cleanup();
  cluster = undefined;
});

describe("say over the wire between two daemons", () => {
  test("an envelope from A is acked by B and waits in B's spool", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const id = randomUUID();

    expect(await a.send("b", { id, text: "hello from a" })).toEqual({ outcome: "delivered" });

    const { items, scanned, truncated } = await cluster.drain(b);
    expect(truncated).toBe(false);
    expect(scanned).toBe(1);
    expect(items).toHaveLength(1);
    expect(items[0]).toMatchObject({ id, kind: "say", from: "a", to: "b", agent: "main", text: "hello from a" });
    expect(a.outbound.sent(id)).toBeUndefined();
    expect(b.config.self.listen.mode).toBe("loopback");
  });

  test("the identical frame replayed is acked as a duplicate and spooled once", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const env: Envelope = { id: randomUUID(), kind: "say", from: "a", to: "b", agent: "main", hop: 0, text: "once" };
    const bytes = encodeFrame(env, a.key("b"));

    const first = await cluster.raw("b", "a");
    first.write(bytes);
    const ack = await first.until("ack");
    expect(ack).toMatchObject({ kind: "ack", replyTo: env.id, from: "b", to: "a" });
    expect(ack.dup).toBeUndefined();

    // A reconnecting sender replays the very same bytes; at-least-once delivery makes that normal traffic.
    const second = await cluster.raw("b", "a");
    second.write(bytes);
    const replay = await second.until("ack");
    expect(replay).toMatchObject({ kind: "ack", replyTo: env.id, dup: true });
    await deadline(second.closed, "the duplicate link to be closed", 1_000).catch(() => undefined);

    const { items, scanned } = await cluster.drain(b);
    expect(scanned).toBe(1);
    expect(items.map((item) => item.id)).toEqual([env.id]);

    // The same replay through A's own queue reports the duplicate to the sender.
    expect(await a.send("b", { id: env.id, text: "once" })).toEqual({ outcome: "duplicate" });
    expect((await cluster.drain(b)).items).toHaveLength(1);
  });

  test("an inbox envelope without an agent is spooled and never becomes an ask", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const session = await b.ipcClient();

    expect(await a.send("b", { kind: "inbox", text: "for later" })).toEqual({ outcome: "delivered" });

    const { items, scanned } = await cluster.drain(b);
    expect(scanned).toBe(1);
    expect(items).toHaveLength(1);
    expect(items[0]).toMatchObject({ kind: "inbox", from: "a", to: "b", text: "for later" });
    expect(items[0]?.agent).toBeUndefined();
    // Nobody is waiting on a reply, and no session was pushed anything that needs an answer.
    expect(session.pushed).toEqual([]);
    expect(b.logs.filter((line) => line.includes("ask"))).toEqual([]);
  });

  test("marking an envelope delivered removes it from the spool while scanned still counts it", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const id = randomUUID();
    expect(await a.send("b", { id, text: "read me" })).toEqual({ outcome: "delivered" });

    await b.spool.markDelivered([id], "session-1", cluster.now());

    const { items, scanned } = await cluster.drain(b);
    expect(items).toEqual([]);
    expect(scanned).toBe(1);
  });

  test("a frame with a valid MAC from an unconfigured peer is refused with unknown_peer", async () => {
    cluster = await startCluster({ ids: ["a", "b", "mallory"], strangers: ["mallory"] });
    const a = cluster.node("a");
    const b = cluster.node("b");
    // A holds no key for mallory, so this frame is signed with a secret B has never seen.
    const impostorKey = deriveKey(Buffer.alloc(32, 9), "a", "mallory", "frame-mac");
    const link = await cluster.raw("b", "mallory", impostorKey);
    link.write(
      encodeFrame({ id: randomUUID(), kind: "say", from: "mallory", to: "b", agent: "main", hop: 0, text: "let me in" }, impostorKey),
    );

    await deadline(link.closed, "B to close the unidentified link");
    expect(link.frames).toEqual([]);
    expect(link.undecodable).toEqual([]);
    expect(b.logs).toContain("warn: unidentified: unknown_peer");
    expect((await cluster.drain(b)).items).toEqual([]);

    // A, which is configured, gets the refusal when it speaks as the unconfigured id.
    const refused = await a.send("mallory", { text: "who are you" }, 1_000);
    expect(refused).toEqual({ outcome: "rejected", code: "unknown_peer" });
  });

  test("hop 1 is refused as unsupported", async () => {
    cluster = await startCluster();
    const b = cluster.node("b");
    const link = await cluster.raw("b", "a");
    link.send({ id: randomUUID(), kind: "say", from: "a", to: "b", agent: "main", hop: 0, text: "first" });
    await link.until("ack");

    link.sendBody({ id: randomUUID(), kind: "say", from: "a", to: "b", agent: "main", hop: 1, text: "relay me" });
    const refusal = await link.until("error");
    expect(refusal.error?.code).toBe("unsupported");
    await deadline(link.closed, "B to close the link after refusing a relay");
    expect((await cluster.drain(b)).items.map((item) => item.text)).toEqual(["first"]);
  });

  test("two concurrent says both arrive as two distinct spool entries", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const first = randomUUID();
    const second = randomUUID();

    const outcomes = await Promise.all([
      a.send("b", { id: first, text: "one" }),
      a.send("b", { id: second, text: "two" }),
    ]);

    expect(outcomes).toEqual([{ outcome: "delivered" }, { outcome: "delivered" }]);
    const { items, scanned } = await cluster.drain(b);
    expect(scanned).toBe(2);
    expect(items).toHaveLength(2);
    expect(new Set(items.map((item) => item.id))).toEqual(new Set([first, second]));
    expect(items.map((item) => item.text).sort()).toEqual(["one", "two"]);
  });
});
