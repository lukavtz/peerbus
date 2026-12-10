import { afterEach, describe, expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import type { Envelope } from "../../src/protocol/envelope.ts";
import type { DaemonFrame } from "../../src/shared/ipc.ts";
import { startCluster, type Cluster, type Session } from "./helpers/nodes.ts";

let cluster: Cluster | undefined;

afterEach(async () => {
  await cluster?.cleanup();
  cluster = undefined;
});

/** Every envelope this session was pushed, in arrival order; only ids are asserted, never frame counts. */
function pushedMail(session: Session): Envelope[] {
  const mail: Envelope[] = [];
  for (const frame of session.pushed) if (frame.t === "mail") mail.push(frame.envelope);
  return mail;
}

function inboxItems(frame: DaemonFrame): Extract<DaemonFrame, { t: "inbox.items" }> {
  if (frame.t !== "inbox.items") throw new Error(`expected inbox.items, got ${frame.t}`);
  return frame;
}

function refusal(frame: DaemonFrame): string {
  if (frame.t !== "error") throw new Error(`expected an error frame, got ${frame.t}`);
  return frame.code;
}

describe("mail routing between the sessions of one daemon", () => {
  test("one envelope is pushed exactly once, to the session that registered first", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const first = await b.ipcClient();
    const second = await b.ipcClient();
    const sub = await b.ipcClient({ kind: "sub" });
    const id = randomUUID();

    expect(await a.send("b", { id, text: "one copy" })).toEqual({ outcome: "delivered" });
    // The push is decided in the same tick the envelope is stored, so once the first copy is in
    // hand every routing decision for this envelope has already been taken.
    await first.waitFor("mail", 1);

    expect(pushedMail(first).map((env) => env.id)).toEqual([id]);
    expect(pushedMail(second)).toEqual([]);
    expect(pushedMail(sub)).toEqual([]);
  });

  test("an envelope addressed to another agent reaches only that agent's session", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const main = await b.ipcClient();
    const other = await b.ipcClient({ agent: "x" });
    const sub = await b.ipcClient({ kind: "sub" });
    const id = randomUUID();

    expect(await a.send("b", { id, agent: "x", text: "for x" })).toEqual({ outcome: "delivered" });
    await other.waitFor("mail", 1);

    expect(pushedMail(other).map((env) => env.id)).toEqual([id]);
    expect(pushedMail(main)).toEqual([]);
    expect(pushedMail(sub)).toEqual([]);
  });

  test("a session that vanishes before reporting delivered hands the envelope to the next one", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const first = await b.ipcClient();
    const second = await b.ipcClient();
    const id = randomUUID();

    expect(await a.send("b", { id, text: "reroute me" })).toEqual({ outcome: "delivered" });
    await first.waitFor("mail", 1);
    first.close();

    const [rerouted] = await second.waitFor("mail", 1);
    expect(rerouted?.envelope.id).toBe(id);
    expect(pushedMail(first).map((env) => env.id)).toEqual([id]);
    // Nothing was reported delivered, so the spool still owes the envelope.
    expect((await cluster.drain(b)).items.map((env) => env.id)).toEqual([id]);
  });

  test("a session that was never handed the id cannot mark it delivered", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const holder = await b.ipcClient();
    const other = await b.ipcClient();
    const id = randomUUID();

    expect(await a.send("b", { id, text: "not yours" })).toEqual({ outcome: "delivered" });
    await holder.waitFor("mail", 1);

    other.send({ t: "delivered", ids: [id] });
    await cluster.until(
      () => b.logs.some((line) => line.includes("ipc delivered refused")),
      1_000,
      "the daemon to refuse a delivered it never handed",
    );

    const { items, scanned } = await cluster.drain(b);
    expect(items.map((env) => env.id)).toEqual([id]);
    expect(scanned).toBe(1);
    expect(pushedMail(other)).toEqual([]);
  });

  test("pull is reserved for the primary session, which still drains the spool", async () => {
    cluster = await startCluster();
    const a = cluster.node("a");
    const b = cluster.node("b");
    const id = randomUUID();

    // Nobody was connected, so the envelope was never pushed and a drain is the only way to it.
    expect(await a.send("b", { id, text: "waiting" })).toEqual({ outcome: "delivered" });
    const primary = await b.ipcClient();
    const sub = await b.ipcClient({ kind: "sub" });

    expect(refusal(await sub.request({ t: "pull", limit: 10 }))).toBe("unsupported");

    const drained = inboxItems(await primary.request({ t: "pull", limit: 10 }));
    expect(drained.items.map((item) => item.envelope.id)).toEqual([id]);
    expect(drained.scanned).toBe(1);
    expect(pushedMail(primary)).toEqual([]);
    expect(pushedMail(sub)).toEqual([]);
  });
});
