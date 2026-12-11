import { describe, expect, test } from "bun:test";
import { PeerBusError } from "../../../src/protocol/errors.ts";
import type { IpcIdentity, RequestFrame } from "../../../src/shared/ipc-client.ts";
import type { AskInFrame, ClientFrame, DaemonFrame, MailItem } from "../../../src/shared/ipc.ts";
import { PeerBusClient, codeOf, OFFLINE, type ClientDeps, type IpcLike } from "../../../src/extension/client.ts";

const IDENTITY: IpcIdentity = { agent: "main", kind: "main", sessionId: "session-1", pid: 4242 };
const READY = { ipcPath: "/tmp/ipc.sock", ipcToken: "token" };

function mailItem(id = "mail-1"): MailItem {
  return { envelope: { id, kind: "say", from: "luxvtz", to: "rea", agent: "main", hop: 0, text: "hi" } };
}

function askIn(): AskInFrame {
  return {
    t: "ask.in",
    id: "ask-1",
    from: "luxvtz",
    node: "luxvtz.tail1234.ts.net",
    maxTokens: 512,
    consentRequired: true,
    questionSha256: "a".repeat(64),
    question: "why?",
  };
}

/** A scripted `IpcClient`: records what it was given and lets a test decide what it answers. */
class FakeIpc implements IpcLike {
  readonly created: Array<{ ipcPath: string; ipcToken: string; identity: IpcIdentity }> = [];
  readonly sent: ClientFrame[] = [];
  readonly requested: Array<[RequestFrame, number]> = [];
  closed = 0;
  connectError: Error | undefined;
  requestError: Error | undefined;
  answer: DaemonFrame = { t: "reply", id: "x", ok: true, outcome: "delivered" };
  handler: ((frame: DaemonFrame) => void) | undefined;
  closeHandler: (() => void) | undefined;

  connect(): Promise<unknown> {
    if (this.connectError !== undefined) return Promise.reject(this.connectError);
    return Promise.resolve({ t: "welcome", self: "rea", peers: [], mode: "loopback" });
  }

  onFrame(handler: (frame: DaemonFrame) => void): void {
    this.handler = handler;
  }

  onClose(handler: () => void): void {
    this.closeHandler = handler;
  }

  /** What the socket does when it dies after the welcome. */
  drop(): void {
    this.closeHandler?.();
  }

  send(frame: ClientFrame): void {
    this.sent.push(frame);
  }

  request(frame: RequestFrame, timeoutMs: number): Promise<DaemonFrame> {
    this.requested.push([frame, timeoutMs]);
    if (this.requestError !== undefined) return Promise.reject(this.requestError);
    return Promise.resolve(this.answer);
  }

  close(): void {
    this.closed += 1;
  }

  push(frame: DaemonFrame): void {
    this.handler?.(frame);
  }
}

interface Harness {
  client: PeerBusClient;
  ipc: FakeIpc;
  mail: MailItem[];
  asks: AskInFrame[];
  logs: string[];
  timers: Array<{ fn: () => void; ms: number }>;
  ready: { value: typeof READY | undefined; error: Error | undefined };
  runTimers(): Promise<void>;
}

function harness(overrides: { connectError?: Error; ready?: typeof READY | undefined; readyError?: Error } = {}): Harness {
  const ipc = new FakeIpc();
  if (overrides.connectError !== undefined) ipc.connectError = overrides.connectError;
  const mail: MailItem[] = [];
  const asks: AskInFrame[] = [];
  const logs: string[] = [];
  const timers: Array<{ fn: () => void; ms: number }> = [];
  const ready = { value: "ready" in overrides ? overrides.ready : READY, error: overrides.readyError };
  const deps: ClientDeps = {
    readReady: async () => {
      if (ready.error !== undefined) throw ready.error;
      return ready.value;
    },
    create: (ipcPath, ipcToken, identity) => {
      ipc.created.push({ ipcPath, ipcToken, identity });
      return ipc;
    },
    identity: IDENTITY,
    schedule: (fn, ms) => {
      timers.push({ fn, ms });
    },
    log: (message) => logs.push(message),
    onMail: (item) => mail.push(item),
    onAsk: (frame) => asks.push(frame),
  };
  return {
    client: new PeerBusClient(deps),
    ipc,
    mail,
    asks,
    logs,
    timers,
    ready,
    runTimers: async () => {
      for (const timer of timers.splice(0)) timer.fn();
      await Promise.resolve();
      await Promise.resolve();
    },
  };
}

describe("PeerBusClient", () => {
  test("connects with the identity from daemon.json", async () => {
    const fake = harness();
    await fake.client.connect();
    expect(fake.client.connected).toBe(true);
    expect(fake.ipc.created).toEqual([{ ipcPath: "/tmp/ipc.sock", ipcToken: "token", identity: IDENTITY }]);
    // Exactly one heartbeat, a third of the daemon's idle window; no retry is armed.
    expect(fake.timers.map((timer) => timer.ms)).toEqual([10_000]);
  });

  test("hello carries the agent and the kind because the daemon routes on them", async () => {
    const fake = harness();
    await fake.client.connect();
    expect(fake.ipc.created[0]!.identity.agent).toBe("main");
    expect(fake.ipc.created[0]!.identity.kind).toBe("main");
  });

  test("a mail frame reaches onMail", async () => {
    const fake = harness();
    await fake.client.connect();
    const frame: DaemonFrame = { t: "mail", ...mailItem() };
    fake.ipc.push(frame);
    expect(fake.mail).toEqual([frame]);
  });

  test("an ask.in frame reaches onAsk", async () => {
    const fake = harness();
    await fake.client.connect();
    fake.ipc.push(askIn());
    expect(fake.asks).toEqual([askIn()]);
  });

  test("an error frame is logged by code only", async () => {
    const fake = harness();
    await fake.client.connect();
    fake.ipc.push({ t: "error", code: "spool_full", message: "secret text" });
    expect(fake.logs).toEqual(["peerbus: daemon reported spool_full"]);
  });

  test("a handler that throws inside the wrapper is contained and logged", async () => {
    const ipc = new FakeIpc();
    const logs: string[] = [];
    const client = new PeerBusClient({
      readReady: async () => READY,
      create: () => ipc,
      identity: IDENTITY,
      schedule: () => {},
      log: (message) => logs.push(message),
      onMail: () => {
        throw new Error("boom");
      },
      onAsk: () => {
        throw new Error("boom");
      },
    });
    await client.connect();
    expect(() => ipc.push({ t: "mail", ...mailItem() })).not.toThrow();
    expect(() => ipc.push(askIn())).not.toThrow();
    expect(logs).toEqual(["peerbus: handler failed: internal", "peerbus: handler failed: internal"]);
  });

  test("request forwards the frame and the timeout", async () => {
    const fake = harness();
    await fake.client.connect();
    const answer = await fake.client.request({ t: "status" }, 1234);
    expect(answer).toEqual({ t: "reply", id: "x", ok: true, outcome: "delivered" });
    expect(fake.ipc.requested).toEqual([[{ t: "status" }, 1234]]);
  });

  test("request rejects with unsupported while offline", async () => {
    const fake = harness({ ready: undefined });
    await fake.client.connect();
    expect(fake.client.connected).toBe(false);
    expect(fake.client.request({ t: "status" }, 10)).rejects.toMatchObject({ code: "unsupported", detail: OFFLINE });
  });

  test("a request timeout surfaces as timeout", async () => {
    const fake = harness();
    await fake.client.connect();
    fake.ipc.requestError = new PeerBusError("timeout", "ipc request timed out");
    expect(fake.client.request({ t: "status" }, 10)).rejects.toMatchObject({ code: "timeout" });
    expect(fake.client.connected).toBe(true);
  });

  test("a dropped connection rejects, drops the client and schedules a retry", async () => {
    const fake = harness();
    await fake.client.connect();
    fake.ipc.requestError = new PeerBusError("internal", "ipc connection closed");
    expect(fake.client.request({ t: "status" }, 10)).rejects.toMatchObject({ code: "internal" });
    expect(fake.client.connected).toBe(false);
    expect(fake.ipc.closed).toBe(1);
    // The beat armed for the dead connection is still registered; the retry is the only new one.
    expect(fake.timers.map((timer) => timer.ms)).toEqual([10_000, 250]);
  });

  test("a failed send is contained, logged and retried", async () => {
    const fake = harness();
    await fake.client.connect();
    fake.ipc.send = () => {
      throw new PeerBusError("internal", "not connected");
    };
    fake.client.send({ t: "delivered", ids: ["mail-1"] });
    expect(fake.logs).toEqual(["peerbus: send failed: internal"]);
    expect(fake.client.connected).toBe(false);
    expect(fake.timers.map((timer) => timer.ms)).toEqual([10_000, 250]);
  });

  test("a frame sent while the handshake is in flight is flushed once it lands", async () => {
    const fake = harness();
    // Mail can arrive before the welcome; its `delivered` must not be lost with it.
    fake.client.send({ t: "delivered", ids: ["mail-1"] });
    expect(fake.ipc.sent).toEqual([]);
    await fake.client.connect();
    expect(fake.ipc.sent).toEqual([{ t: "delivered", ids: ["mail-1"] }]);
  });

  test("a frame sent after close is dropped", async () => {
    const fake = harness();
    await fake.client.connect();
    fake.client.close();
    fake.client.send({ t: "delivered", ids: ["mail-1"] });
    await fake.client.connect();
    expect(fake.ipc.sent).toEqual([]);
  });

  test("a dropped connection forgets the frames queued for it", async () => {
    const fake = harness();
    await fake.client.connect();
    fake.ipc.send = () => {
      throw new PeerBusError("internal", "ipc connection closed");
    };
    fake.client.send({ t: "delivered", ids: ["mail-1"] });
    expect(fake.client.connected).toBe(false);
    // The retry reconnects with the same fake, whose `send` still throws: nothing is replayed.
    fake.ipc.send = (frame) => void fake.ipc.sent.push(frame);
    await fake.runTimers();
    expect(fake.client.connected).toBe(true);
    expect(fake.ipc.sent).toEqual([]);
  });

  test("the beat keeps a live connection alive and is the only frame it sends", async () => {
    const fake = harness();
    await fake.client.connect();
    const beats = fake.timers.splice(0);
    expect(beats.map((timer) => timer.ms)).toEqual([10_000]);
    beats[0]!.fn();
    expect(fake.ipc.sent).toEqual([{ t: "ping" }]);
    // It re-arms itself, so an idle session keeps beating for as long as it is connected.
    expect(fake.timers.map((timer) => timer.ms)).toEqual([10_000]);
  });

  test("a socket that dies after the welcome drops the client and reconnects on the backoff", async () => {
    const fake = harness();
    await fake.client.connect();
    fake.ipc.drop();
    expect(fake.client.connected).toBe(false);
    // Offline until it is back: a request reports the tool as unsupported rather than writing.
    expect(fake.client.request({ t: "status" }, 10)).rejects.toMatchObject({ code: "unsupported", detail: OFFLINE });
    expect(fake.ipc.requested).toEqual([]);
    expect(fake.timers.map((timer) => timer.ms)).toEqual([10_000, 250]);
    await fake.runTimers();
    expect(fake.client.connected).toBe(true);
    expect(fake.ipc.created).toHaveLength(2);
  });

  test("a beat armed before a drop does not fire against the dead client", async () => {
    const fake = harness();
    await fake.client.connect();
    const beats = fake.timers.splice(0);
    fake.ipc.drop();
    beats[0]!.fn();
    expect(fake.ipc.sent).toEqual([]);
    expect(fake.client.connected).toBe(false);
    // One reconnect, one beat: the void beat neither sent nor re-armed.
    await fake.runTimers();
    expect(fake.timers.map((timer) => timer.ms)).toEqual([10_000]);
  });

  test("close() stops the beat for good: none is sent and none is scheduled", async () => {
    const fake = harness();
    await fake.client.connect();
    const beats = fake.timers.splice(0);
    fake.client.close();
    beats[0]!.fn();
    expect(fake.ipc.sent).toEqual([]);
    expect(fake.timers).toEqual([]);
    // The beat of a connection opened later still sends nothing, and `close()` schedules nothing.
    await fake.client.connect();
    const later = fake.timers.splice(0);
    expect(later.map((timer) => timer.ms)).toEqual([10_000]);
    fake.client.close();
    later[0]!.fn();
    expect(fake.ipc.sent).toEqual([]);
    expect(fake.timers).toEqual([]);
  });

  test("a ping whose send fails drops the connection and arms no beat for it", async () => {
    const fake = harness();
    await fake.client.connect();
    const beats = fake.timers.splice(0);
    fake.ipc.send = () => {
      throw new PeerBusError("internal", "not connected");
    };
    beats[0]!.fn();
    expect(fake.logs).toEqual(["peerbus: send failed: internal"]);
    expect(fake.client.connected).toBe(false);
    expect(fake.timers.map((timer) => timer.ms)).toEqual([250]);
  });

  test("a missing daemon.json schedules a retry with the backoff sequence", async () => {
    const fake = harness({ ready: undefined });
    await fake.client.connect();
    const delays: number[] = [];
    for (let attempt = 0; attempt < 8; attempt += 1) {
      delays.push(fake.timers[fake.timers.length - 1]!.ms);
      await fake.runTimers();
    }
    expect(delays).toEqual([250, 500, 1000, 2000, 4000, 5000, 5000, 5000]);
  });

  test("a refused connect is logged, closed and retried", async () => {
    const fake = harness({ connectError: new PeerBusError("peer_identity_mismatch", "ipc token rejected") });
    await fake.client.connect();
    expect(fake.client.connected).toBe(false);
    expect(fake.ipc.closed).toBe(1);
    expect(fake.logs).toEqual(["peerbus: connect failed: peer_identity_mismatch"]);
    expect(fake.timers).toHaveLength(1);
  });

  test("a failing readReady is contained and retried", async () => {
    const fake = harness({ readyError: new Error("EACCES") });
    await fake.client.connect();
    expect(fake.logs).toEqual(["peerbus: connect failed: internal"]);
    expect(fake.timers).toHaveLength(1);
  });

  test("a successful retry resets the backoff", async () => {
    const fake = harness({ ready: undefined });
    await fake.client.connect();
    await fake.runTimers();
    await fake.runTimers();
    expect(fake.timers.map((timer) => timer.ms)).toEqual([1000]);
    fake.ready.value = READY;
    await fake.runTimers();
    expect(fake.client.connected).toBe(true);
    // The next failure starts again at the first delay.
    fake.client.close();
    await fake.client.connect();
    fake.ready.value = undefined;
    fake.client.close();
    // One beat per successful connection, none re-armed by the close.
    expect(fake.timers.map((timer) => timer.ms)).toEqual([10_000, 10_000]);
  });

  test("close drops the client and stops retrying", async () => {
    const fake = harness();
    await fake.client.connect();
    fake.client.close();
    expect(fake.client.connected).toBe(false);
    expect(fake.ipc.closed).toBe(1);
    // The beat armed before the close is still registered, and `close()` re-arms nothing.
    expect(fake.timers.map((timer) => timer.ms)).toEqual([10_000]);
    // A scheduled retry that fires after close must not reconnect.
    await fake.client.connect();
    fake.ready.value = undefined;
    await fake.client.connect();
    fake.client.close();
    const pending = fake.timers.splice(0);
    for (const timer of pending) timer.fn();
    await Promise.resolve();
    expect(fake.client.connected).toBe(false);
  });

  test("reconnect after close is possible", async () => {
    const fake = harness();
    await fake.client.connect();
    fake.client.close();
    await fake.client.connect();
    expect(fake.client.connected).toBe(true);
    expect(fake.ipc.created).toHaveLength(2);
  });
});

describe("codeOf", () => {
  test("maps PeerBusError to its code and anything else to internal", () => {
    expect(codeOf(new PeerBusError("blob_corrupt"))).toBe("blob_corrupt");
    expect(codeOf(new Error("x"))).toBe("internal");
    expect(codeOf(undefined)).toBe("internal");
  });
});
