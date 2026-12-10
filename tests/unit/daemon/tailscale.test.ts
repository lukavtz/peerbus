import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { PeerBusError } from "../../../src/protocol/errors.ts";
import {
  assertNodeMatches,
  defaultExec,
  parseStatus,
  parseWhois,
  selfIPv4,
  status,
  waitReady,
  whois,
  type Exec,
} from "../../../src/daemon/tailscale.ts";

const fixture = (name: string): string => readFileSync(join(import.meta.dir, "../../fixtures/tailscale", name), "utf8");

/** Records the argv it was called with and replays one canned result. */
function fakeExec(result: { code: number; stdout?: string; stderr?: string }): Exec & { calls: string[][] } {
  const calls: string[][] = [];
  const exec = async (args: readonly string[]): Promise<{ code: number; stdout: string; stderr: string }> => {
    calls.push([...args]);
    return { code: result.code, stdout: result.stdout ?? "", stderr: result.stderr ?? "" };
  };
  return Object.assign(exec, { calls });
}

async function codeOf(run: Promise<unknown>): Promise<string> {
  const err = await run.then(
    () => null,
    (e: unknown) => e,
  );
  expect(err).toBeInstanceOf(PeerBusError);
  return (err as PeerBusError).code;
}

describe("parseStatus", () => {
  test("a running backend yields the self name without the trailing dot, the self IPs and the peers", () => {
    expect(parseStatus(fixture("status-running.json"))).toEqual({
      backendState: "Running",
      selfDnsName: "luxvtz.tail1234.ts.net",
      selfIps: ["fd7a:115c:a1e0::1", "100.101.102.103"],
      peers: [
        { hostname: "rea", dnsName: "rea.tail1234.ts.net", ips: ["100.101.102.104", "fd7a:115c:a1e0::2"], online: true },
        { hostname: "nas", dnsName: "nas.tail1234.ts.net", ips: ["100.101.102.105"], online: false },
      ],
    });
  });

  test("a logged-out backend has no self name, no IPs and no peers", () => {
    expect(parseStatus(fixture("status-nostate.json"))).toEqual({
      backendState: "NoState",
      selfDnsName: null,
      selfIps: [],
      peers: [],
    });
  });

  test("missing and wrongly typed fields degrade to empty values", () => {
    expect(parseStatus("null")).toEqual({ backendState: "", selfDnsName: null, selfIps: [], peers: [] });
    expect(parseStatus("[]")).toEqual({ backendState: "", selfDnsName: null, selfIps: [], peers: [] });
    expect(
      parseStatus(
        JSON.stringify({
          BackendState: 5,
          Self: { DNSName: 7, TailscaleIPs: ["100.64.0.1", 1, null] },
          Peer: { a: null, b: "str", c: { HostName: 1, DNSName: null, TailscaleIPs: "x", Online: "yes" } },
        }),
      ),
    ).toEqual({
      backendState: "",
      selfDnsName: null,
      selfIps: ["100.64.0.1"],
      peers: [
        { hostname: "", dnsName: "", ips: [], online: false },
        { hostname: "", dnsName: "", ips: [], online: false },
        { hostname: "", dnsName: "", ips: [], online: false },
      ],
    });
  });

  test("malformed JSON is an internal error", () => {
    expect(() => parseStatus("{")).toThrow(PeerBusError);
  });
});

describe("parseWhois", () => {
  test("the node name loses its trailing dot and the stable id is kept", () => {
    expect(parseWhois(fixture("whois-ok.json"))).toEqual({ node: "rea.tail1234.ts.net", stableId: "nReaCNTRL" });
  });

  test("an answer without a node is an internal error", () => {
    for (const text of [fixture("whois-missing.json"), "null", '{"Node":{}}']) {
      try {
        parseWhois(text);
        throw new Error("expected a throw");
      } catch (err) {
        expect((err as PeerBusError).code).toBe("internal");
        expect((err as PeerBusError).detail).toBe("tailscale whois: no node for address");
      }
    }
  });

  test("malformed JSON is an internal error", () => {
    try {
      parseWhois("{");
      throw new Error("expected a throw");
    } catch (err) {
      expect((err as PeerBusError).code).toBe("internal");
      expect((err as PeerBusError).detail).toBe("tailscale whois: malformed JSON");
    }
  });
});

describe("selfIPv4", () => {
  const pick = (...ips: string[]): string | undefined => {
    try {
      return selfIPv4({ backendState: "Running", selfDnsName: null, selfIps: ips, peers: [] });
    } catch {
      return undefined;
    }
  };

  test("picks the IPv4 out of a mixed list", () => {
    expect(pick("fd7a:115c:a1e0::1", "100.101.102.103", "100.101.102.104")).toBe("100.101.102.103");
    expect(pick("100.64.0.0")).toBe("100.64.0.0");
    expect(pick("100.127.255.255")).toBe("100.127.255.255");
  });

  test("reserved and out-of-range addresses are not node addresses", () => {
    for (const ip of [
      "100.100.100.100",
      "100.100.0.1",
      "100.100.100.1",
      "100.115.92.1",
      "100.115.93.255",
      "100.63.255.255",
      "100.128.0.1",
      "100.1.256.1",
      "100.1.1.256",
      "10.0.0.1",
      "fd7a:115c:a1e0::1",
    ]) {
      expect(pick(ip)).toBeUndefined();
    }
    expect(pick("100.115.91.255", "100.115.94.0")).toBe("100.115.91.255");
  });

  test("a logged-out node has no address", () => {
    expect(() => selfIPv4(parseStatus(fixture("status-nostate.json")))).toThrow(
      new PeerBusError("unsupported", "no tailnet IPv4 address"),
    );
  });
});

describe("assertNodeMatches", () => {
  test("equal names, and names differing only by case or a trailing dot, match", () => {
    expect(() => assertNodeMatches("rea.tail1234.ts.net", "rea.tail1234.ts.net")).not.toThrow();
    expect(() => assertNodeMatches("Rea.Tail1234.ts.net.", "rea.tail1234.ts.net")).not.toThrow();
    expect(() => assertNodeMatches("rea.tail1234.ts.net", "REA.TAIL1234.TS.NET.")).not.toThrow();
  });

  test("a different node is a peer identity mismatch", () => {
    try {
      assertNodeMatches("nas.tail1234.ts.net", "rea.tail1234.ts.net");
      throw new Error("expected a throw");
    } catch (err) {
      expect((err as PeerBusError).code).toBe("peer_identity_mismatch");
    }
    expect(() => assertNodeMatches("rea.tail1234.ts.net.evil.example", "rea.tail1234.ts.net")).toThrow(PeerBusError);
  });
});

describe("CLI wrappers", () => {
  test("status passes status --json and parses the output", async () => {
    const exec = fakeExec({ code: 0, stdout: fixture("status-running.json") });
    expect((await status(exec)).backendState).toBe("Running");
    expect(exec.calls).toEqual([["status", "--json"]]);
  });

  test("whois passes whois --json <ip> and parses the output", async () => {
    const exec = fakeExec({ code: 0, stdout: fixture("whois-ok.json") });
    expect(await whois(exec, "100.101.102.104")).toEqual({ node: "rea.tail1234.ts.net", stableId: "nReaCNTRL" });
    expect(exec.calls).toEqual([["whois", "--json", "100.101.102.104"]]);
  });

  test("a whois answer without a node is an error", async () => {
    expect(await codeOf(whois(fakeExec({ code: 0, stdout: fixture("whois-missing.json") }), "100.101.102.104"))).toBe("internal");
  });

  test("waitReady passes the timeout rounded up to seconds", async () => {
    const exec = fakeExec({ code: 0 });
    await waitReady(exec, 30_000);
    await waitReady(exec, 30_001);
    expect(exec.calls).toEqual([
      ["wait", "--timeout=30s"],
      ["wait", "--timeout=31s"],
    ]);
  });

  test("a non-zero exit is internal, with the stderr tail capped at 200 characters", async () => {
    const stderr = `head-${"x".repeat(300)}-tail`;
    const exec = fakeExec({ code: 1, stderr });
    const err = (await status(exec).catch((e: unknown) => e)) as PeerBusError;
    expect(err.code).toBe("internal");
    expect(err.detail).toBe(`tailscale: ${stderr.slice(-200)}`);
    expect(err.detail).toHaveLength("tailscale: ".length + 200);
    expect(await codeOf(whois(exec, "100.64.0.1"))).toBe("internal");
    expect(await codeOf(waitReady(exec, 1000))).toBe("internal");
  });
});

describe("defaultExec", () => {
  test("a successful run returns code 0 with stdout and stderr", async () => {
    const result = await defaultExec(process.execPath, ["-e", "process.stdout.write('out'); process.stderr.write('err')"]);
    expect(result).toEqual({ code: 0, stdout: "out", stderr: "err" });
  });

  test("a non-zero exit returns its code and streams", async () => {
    const result = await defaultExec(process.execPath, ["-e", "process.stderr.write('boom'); process.exit(3)"]);
    expect(result.code).toBe(3);
    expect(result.stderr).toBe("boom");
  });

  test("a missing binary is unsupported", async () => {
    const err = (await defaultExec(join(import.meta.dir, "no-such-tailscale-binary"), ["status"]).catch((e: unknown) => e)) as PeerBusError;
    expect(err).toBeInstanceOf(PeerBusError);
    expect(err.code).toBe("unsupported");
    expect(err.detail).toBe("tailscale not found");
  });

  test("a failure without an exit code is reported as code 1", async () => {
    const result = await defaultExec(process.execPath, ["-e", `process.stdout.write("x".repeat(${9 * 1024 * 1024}))`]);
    expect(result.code).toBe(1);
    expect(result.stdout.length).toBeGreaterThan(0);
  });
});
