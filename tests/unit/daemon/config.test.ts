import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, readdir, readFile, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  formatPairCode,
  loadConfig,
  parseConfig,
  parsePairCode,
  saveConfig,
  type Config,
} from "../../../src/daemon/config.ts";
import { PeerBusError } from "../../../src/protocol/errors.ts";
import { MAX_PEERS } from "../../../src/protocol/limits.ts";

const SECRET = "A".repeat(43);
let root = "";

const base: Config = {
  self: { id: "luxvtz", listen: { mode: "tailnet", port: 9737 } },
  peers: {
    rea: { host: "rea.tail1234.ts.net", port: 9737, node: "rea.tail1234.ts.net", ask: "confirm" },
    nas: { host: "100.101.102.105", port: 9737, node: "nas.tail1234.ts.net", ask: "deny", ip: "100.101.102.105" },
  },
  daemon: { script: null },
};

function variant(mutate: (raw: Record<string, any>) => void): string {
  const raw = structuredClone(base) as unknown as Record<string, any>;
  mutate(raw);
  return JSON.stringify(raw);
}

function rejects(text: string, detail: string): void {
  expect(() => parseConfig(text)).toThrow(PeerBusError);
  try {
    parseConfig(text);
  } catch (err) {
    expect((err as PeerBusError).code).toBe("bad_envelope");
    expect((err as PeerBusError).detail).toBe(detail);
  }
}

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), "peerbus-config-"));
});

afterEach(async () => {
  await rm(root, { recursive: true, force: true });
});

describe("parseConfig", () => {
  test("a valid config round-trips", () => {
    expect(parseConfig(JSON.stringify(base))).toEqual(base);
  });

  test("a config without peers or daemon script is valid", () => {
    const text = JSON.stringify({ self: { id: "a", listen: { mode: "loopback", port: 1 } }, peers: {}, daemon: { script: "/x/main.ts" } });
    expect(parseConfig(text)).toEqual({ self: { id: "a", listen: { mode: "loopback", port: 1 } }, peers: {}, daemon: { script: "/x/main.ts" } });
  });

  test("a single-character self id and a 32-character peer id are valid", () => {
    const id = `a${"b".repeat(31)}`;
    const text = variant((raw) => {
      raw["peers"] = { [id]: raw["peers"]["rea"] };
    });
    expect(parseConfig(text).peers[id]?.node).toBe("rea.tail1234.ts.net");
  });

  test("malformed JSON is rejected", () => {
    rejects("{", "config is not valid JSON");
  });

  test("a non-object root is rejected", () => {
    rejects("[]", "config must be an object");
  });

  test("bad self ids are rejected", () => {
    for (const id of ["Luxvtz", "-lux", "lux_vtz", "lux.vtz", "", "a".repeat(33), 7, null]) {
      rejects(variant((raw) => (raw["self"]["id"] = id)), "self.id must match ^[a-z0-9][a-z0-9-]{0,31}$");
    }
  });

  test("self.id among the peers is rejected", () => {
    rejects(variant((raw) => (raw["peers"]["luxvtz"] = raw["peers"]["rea"])), "self.id must not appear among the peers");
  });

  test("a peer id that differs from a valid one only by case is rejected", () => {
    rejects(variant((raw) => (raw["peers"]["Rea"] = raw["peers"]["rea"])), "peer id must match ^[a-z0-9][a-z0-9-]{0,31}$");
  });

  test("ports outside 1..65535 and non-integers are rejected", () => {
    for (const port of [0, 65536, 9737.5, -1, "9737", null]) {
      rejects(variant((raw) => (raw["peers"]["rea"]["port"] = port)), "peer port must be an integer 1..65535");
      rejects(variant((raw) => (raw["self"]["listen"]["port"] = port)), "self.listen.port must be an integer 1..65535");
    }
  });

  test("an unknown listen mode is rejected", () => {
    rejects(variant((raw) => (raw["self"]["listen"]["mode"] = "public")), "self.listen.mode must be tailnet or loopback");
  });

  test(`more than ${MAX_PEERS} peers are rejected`, () => {
    const peers: Record<string, unknown> = {};
    for (let i = 0; i <= MAX_PEERS; i += 1) peers[`p${i}`] = { host: "h", port: 1, node: "n", ask: "allow" };
    rejects(variant((raw) => (raw["peers"] = peers)), `config holds more than ${MAX_PEERS} peers`);
    delete peers[`p${MAX_PEERS}`];
    expect(Object.keys(parseConfig(variant((raw) => (raw["peers"] = peers))).peers)).toHaveLength(MAX_PEERS);
  });

  test("a bad ask policy is rejected", () => {
    for (const ask of ["yes", "ALLOW", true, undefined]) {
      rejects(variant((raw) => (raw["peers"]["rea"]["ask"] = ask)), "peer ask must be allow, confirm or deny");
    }
  });

  test("an unknown top-level key is rejected", () => {
    rejects(variant((raw) => (raw["secret"] = SECRET)), "config has an unknown top-level key");
  });

  test("host and node with whitespace or control characters are rejected", () => {
    for (const bad of ["rea tail.ts.net", "rea\ttail", "rea\ntail", "rea\u0000tail", "rea\u007ftail", "rea\u0085tail", "", 5, null]) {
      rejects(variant((raw) => (raw["peers"]["rea"]["host"] = bad)), "peer host must be a non-empty string without whitespace or control characters");
      rejects(variant((raw) => (raw["peers"]["rea"]["node"] = bad)), "peer node must be a non-empty string without whitespace or control characters");
      rejects(variant((raw) => (raw["peers"]["rea"]["ip"] = bad)), "peer ip must be a non-empty string without whitespace or control characters");
    }
  });

  test("wrongly typed sections are rejected", () => {
    rejects(variant((raw) => (raw["self"] = "luxvtz")), "self must be an object");
    rejects(variant((raw) => (raw["self"]["listen"] = null)), "self.listen must be an object");
    rejects(variant((raw) => (raw["peers"] = [])), "peers must be an object");
    rejects(variant((raw) => (raw["peers"]["rea"] = 1)), "peer must be an object");
    rejects(variant((raw) => (raw["daemon"] = 1)), "daemon must be an object");
    rejects(variant((raw) => (raw["daemon"]["script"] = 1)), "daemon.script must be a string or null");
  });
});

describe("loadConfig and saveConfig", () => {
  test("a missing file is unsupported with the pair hint", async () => {
    const err = await loadConfig(join(root, "nope", "config.json")).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(PeerBusError);
    expect((err as PeerBusError).code).toBe("unsupported");
    expect((err as PeerBusError).detail).toBe("no config; run: peerbus pair");
  });

  test("a read failure other than ENOENT propagates", async () => {
    const dir = join(root, "dir");
    await mkdir(dir);
    expect(await loadConfig(dir).catch((e: unknown) => (e as NodeJS.ErrnoException).code)).toBe("EISDIR");
  });

  test("saveConfig creates the directory 0700, round-trips, leaves no temp file and is 0600 on POSIX", async () => {
    const file = join(root, "nested", "config.json");
    await saveConfig(file, base);
    expect(await loadConfig(file)).toEqual(base);
    expect(await readdir(join(root, "nested"))).toEqual(["config.json"]);
    await saveConfig(file, { ...base, daemon: { script: "/x/main.ts" } });
    expect((await loadConfig(file)).daemon.script).toBe("/x/main.ts");
    expect((await readFile(file, "utf8")).endsWith("\n")).toBe(true);
    if (process.platform !== "win32") {
      expect((await stat(file)).mode & 0o777).toBe(0o600);
      expect((await stat(join(root, "nested"))).mode & 0o777).toBe(0o700);
    }
  });
});

describe("pair codes", () => {
  test("format and parse round-trip", () => {
    const code = formatPairCode("luxvtz", "luxvtz.tail1234.ts.net", 9737, SECRET);
    expect(code).toBe(`peerbus1:luxvtz:luxvtz.tail1234.ts.net:9737:${SECRET}`);
    expect(parsePairCode(code)).toEqual({ selfId: "luxvtz", host: "luxvtz.tail1234.ts.net", port: 9737, secret: SECRET });
  });

  test("wrong version tag, field count, port, self id, host and secret are rejected", () => {
    const code = formatPairCode("luxvtz", "host", 9737, SECRET);
    const bad: Array<[string, string]> = [
      [`peerbus2:luxvtz:host:9737:${SECRET}`, "pair code must be peerbus1:<selfId>:<host>:<port>:<secret>"],
      [`peerbus1:luxvtz:host:9737`, "pair code must be peerbus1:<selfId>:<host>:<port>:<secret>"],
      [`peerbus1:luxvtz:host:9737:${SECRET}:x`, "pair code must be peerbus1:<selfId>:<host>:<port>:<secret>"],
      [`peerbus1:luxvtz:host:0:${SECRET}`, "pair code port must be an integer 1..65535"],
      [`peerbus1:luxvtz:host:65536:${SECRET}`, "pair code port must be an integer 1..65535"],
      [`peerbus1:luxvtz:host:97.5:${SECRET}`, "pair code port must be an integer 1..65535"],
      [`peerbus1:luxvtz:host:09737:${SECRET}`, "pair code port must be an integer 1..65535"],
      [`peerbus1:luxvtz:host:1e3:${SECRET}`, "pair code port must be an integer 1..65535"],
      [`peerbus1:luxvtz:host:+5:${SECRET}`, "pair code port must be an integer 1..65535"],
      [`peerbus1:Luxvtz:host:9737:${SECRET}`, "pair code selfId must match ^[a-z0-9][a-z0-9-]{0,31}$"],
      ["peerbus1:luxvtz:ho st:9737:" + SECRET, "pair code host must be a non-empty string without whitespace or control characters"],
      [`peerbus1:luxvtz:host:9737:${"A".repeat(42)}`, "pair code secret must be 43 base64url characters"],
      [`peerbus1:luxvtz:host:9737:${"A".repeat(42)}+`, "pair code secret must be 43 base64url characters"],
    ];
    for (const [text, detail] of bad) {
      expect(() => parsePairCode(text)).toThrow(PeerBusError);
      try {
        parsePairCode(text);
      } catch (err) {
        expect((err as PeerBusError).code).toBe("bad_envelope");
        expect((err as PeerBusError).detail).toBe(detail);
      }
    }
  });

  test("formatPairCode validates its inputs", () => {
    const bad: Array<() => string> = [
      () => formatPairCode("Luxvtz", "host", 9737, SECRET),
      () => formatPairCode("luxvtz", "ho st", 9737, SECRET),
      () => formatPairCode("luxvtz", "host", 0, SECRET),
      () => formatPairCode("luxvtz", "host", 9737, "short"),
    ];
    for (const make of bad) expect(make).toThrow(PeerBusError);
  });
});
