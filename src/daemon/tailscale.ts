import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { PeerBusError } from "../protocol/errors.ts";

export interface TailscaleStatus {
  backendState: string;
  selfDnsName: string | null;
  selfIps: string[];
  peers: Array<{ hostname: string; dnsName: string; ips: string[]; online: boolean }>;
}

export type Exec = (args: readonly string[]) => Promise<{ code: number; stdout: string; stderr: string }>;

const execFileAsync = promisify(execFile);

function object(value: unknown): Record<string, unknown> | null {
  return typeof value === "object" && value !== null && !Array.isArray(value) ? (value as Record<string, unknown>) : null;
}

function text(value: unknown): string {
  return typeof value === "string" ? value : "";
}

function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((v): v is string => typeof v === "string") : [];
}

function stripDot(name: string): string {
  return name.endsWith(".") ? name.slice(0, -1) : name;
}

export function parseStatus(json: string): TailscaleStatus {
  let raw: unknown;
  try {
    raw = JSON.parse(json);
  } catch {
    throw new PeerBusError("internal", "tailscale status: malformed JSON");
  }
  const root = object(raw) ?? {};
  const self = object(root["Self"]) ?? {};
  const dnsName = text(self["DNSName"]);
  const peerMap = object(root["Peer"]) ?? {};
  return {
    backendState: text(root["BackendState"]),
    selfDnsName: dnsName.length > 0 ? stripDot(dnsName) : null,
    selfIps: strings(self["TailscaleIPs"]),
    peers: Object.entries(peerMap).map(([, peer]) => {
      const entry = object(peer) ?? {};
      return {
        hostname: text(entry["HostName"]),
        dnsName: stripDot(text(entry["DNSName"])),
        ips: strings(entry["TailscaleIPs"]),
        online: entry["Online"] === true,
      };
    }),
  };
}

export function parseWhois(json: string): { node: string; stableId: string } {
  let raw: unknown;
  try {
    raw = JSON.parse(json);
  } catch {
    throw new PeerBusError("internal", "tailscale whois: malformed JSON");
  }
  const node = object(object(raw)?.["Node"]);
  const name = text(node?.["Name"]);
  if (name.length === 0) throw new PeerBusError("internal", "tailscale whois: no node for address");
  return { node: stripDot(name), stableId: text(node?.["StableID"]) };
}

function isNodeIPv4(ip: string): boolean {
  const m = /^100\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(ip);
  if (m === null) return false;
  const b = Number(m[1]);
  const c = Number(m[2]);
  const d = Number(m[3]);
  if (b < 64 || b > 127 || c > 255 || d > 255) return false;
  // Quad100 and the 100.100.0.0/24, 100.115.92.0/23 service ranges are not node addresses.
  return !(b === 100 && c === 0) && !(b === 100 && c === 100) && !(b === 115 && (c === 92 || c === 93));
}

export function selfIPv4(status: TailscaleStatus): string {
  const ip = status.selfIps.find(isNodeIPv4);
  if (ip === undefined) throw new PeerBusError("unsupported", "no tailnet IPv4 address");
  return ip;
}

export function assertNodeMatches(actual: string, expected: string): void {
  const normalize = (name: string): string => stripDot(name).toLowerCase();
  if (normalize(actual) !== normalize(expected)) {
    throw new PeerBusError("peer_identity_mismatch", "whois node does not match the configured peer node");
  }
}

async function run(exec: Exec, args: readonly string[]): Promise<string> {
  const result = await exec(args);
  if (result.code !== 0) throw new PeerBusError("internal", `tailscale: ${result.stderr.trim().slice(-200)}`);
  return result.stdout;
}

export async function status(exec: Exec): Promise<TailscaleStatus> {
  return parseStatus(await run(exec, ["status", "--json"]));
}

export async function whois(exec: Exec, ip: string): Promise<{ node: string; stableId: string }> {
  return parseWhois(await run(exec, ["whois", "--json", ip]));
}

export async function waitReady(exec: Exec, timeoutMs: number): Promise<void> {
  await run(exec, ["wait", `--timeout=${Math.ceil(timeoutMs / 1000)}s`]);
}

export async function defaultExec(
  binary: string,
  args: readonly string[],
): Promise<{ code: number; stdout: string; stderr: string }> {
  try {
    const { stdout, stderr } = await execFileAsync(binary, [...args], { maxBuffer: 8 * 1024 * 1024, windowsHide: true });
    return { code: 0, stdout, stderr };
  } catch (err) {
    // execFile rejects with an Error that carries `code`, `stdout` and `stderr`.
    const e = err as { code?: unknown; stdout?: unknown; stderr?: unknown };
    if (e.code === "ENOENT") throw new PeerBusError("unsupported", "tailscale not found");
    return { code: typeof e.code === "number" ? e.code : 1, stdout: text(e.stdout), stderr: text(e.stderr) };
  }
}
