import { randomUUID } from "node:crypto";
import { chmod, mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import { PeerBusError } from "../protocol/errors.ts";
import { MAX_PEERS } from "../protocol/limits.ts";

export interface PeerConfig {
  host: string;
  port: number;
  node: string;
  ask: "allow" | "confirm" | "deny";
  ip?: string;
}

export interface Config {
  self: { id: string; listen: { mode: "tailnet" | "loopback"; port: number } };
  peers: Record<string, PeerConfig>;
  daemon: { script: string | null };
}

const TOP_KEYS: Record<string, true> = { self: true, peers: true, daemon: true };
const PEER_ID = /^[a-z0-9][a-z0-9-]{0,31}$/;
const HOST_RE = /[\s\p{Cc}]/u;
const SECRET_RE = /^[A-Za-z0-9_-]{43}$/;

function fail(detail: string): never {
  throw new PeerBusError("bad_envelope", detail);
}

function record(value: unknown, where: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) fail(`${where} must be an object`);
  return value as Record<string, unknown>;
}

function checkId(value: unknown, where: string): string {
  if (typeof value !== "string" || !PEER_ID.test(value)) fail(`${where} must match ${PEER_ID.source}`);
  return value;
}

function checkHost(value: unknown, where: string): string {
  if (typeof value !== "string" || value.length === 0 || HOST_RE.test(value)) {
    fail(`${where} must be a non-empty string without whitespace or control characters`);
  }
  return value;
}

function checkPort(value: unknown, where: string): number {
  if (typeof value !== "number" || !Number.isInteger(value) || value < 1 || value > 65535) {
    fail(`${where} must be an integer 1..65535`);
  }
  return value;
}

function checkSecret(value: unknown): string {
  if (typeof value !== "string" || !SECRET_RE.test(value)) fail("pair code secret must be 43 base64url characters");
  return value;
}

export function parseConfig(text: string): Config {
  let raw: unknown;
  try {
    raw = JSON.parse(text);
  } catch {
    fail("config is not valid JSON");
  }
  const root = record(raw, "config");
  for (const key of Object.keys(root)) {
    if (TOP_KEYS[key] !== true) fail("config has an unknown top-level key");
  }

  const self = record(root["self"], "self");
  const selfId = checkId(self["id"], "self.id");
  const listen = record(self["listen"], "self.listen");
  const mode = listen["mode"];
  if (mode !== "tailnet" && mode !== "loopback") fail("self.listen.mode must be tailnet or loopback");

  const peersRaw = record(root["peers"], "peers");
  const peerIds = Object.keys(peersRaw);
  if (peerIds.length > MAX_PEERS) fail(`config holds more than ${MAX_PEERS} peers`);
  const peers: Record<string, PeerConfig> = {};
  for (const id of peerIds) {
    checkId(id, "peer id");
    if (id === selfId) fail("self.id must not appear among the peers");
    const peer = record(peersRaw[id], "peer");
    const ask = peer["ask"];
    if (ask !== "allow" && ask !== "confirm" && ask !== "deny") fail("peer ask must be allow, confirm or deny");
    const entry: PeerConfig = {
      host: checkHost(peer["host"], "peer host"),
      port: checkPort(peer["port"], "peer port"),
      node: checkHost(peer["node"], "peer node"),
      ask,
    };
    const ip = peer["ip"];
    if (ip !== undefined) entry.ip = checkHost(ip, "peer ip");
    peers[id] = entry;
  }

  const daemon = record(root["daemon"], "daemon");
  const script = daemon["script"];
  if (script !== null && typeof script !== "string") fail("daemon.script must be a string or null");

  return {
    self: { id: selfId, listen: { mode, port: checkPort(listen["port"], "self.listen.port") } },
    peers,
    daemon: { script },
  };
}

export async function loadConfig(file: string): Promise<Config> {
  let text: string;
  try {
    text = await readFile(file, "utf8");
  } catch (err) {
    if (typeof err === "object" && err !== null && "code" in err && err.code === "ENOENT") {
      throw new PeerBusError("unsupported", "no config; run: peerbus pair");
    }
    throw err;
  }
  return parseConfig(text);
}

export async function saveConfig(file: string, config: Config): Promise<void> {
  const tmp = `${file}.${randomUUID()}.tmp`;
  await mkdir(dirname(file), { recursive: true, mode: 0o700 });
  await writeFile(tmp, `${JSON.stringify(config, null, 2)}\n`, { mode: 0o600, flag: "wx" });
  await chmod(tmp, 0o600); // `mode` is subject to umask
  await rename(tmp, file);
}

export function parsePairCode(code: string): { selfId: string; host: string; port: number; secret: string } {
  const parts = code.split(":");
  const [tag, selfId, host, portText, secret, ...rest] = parts;
  if (rest.length > 0 || tag !== "peerbus1" || selfId === undefined || host === undefined || portText === undefined || secret === undefined) {
    fail("pair code must be peerbus1:<selfId>:<host>:<port>:<secret>");
  }
  const port = Number(portText);
  if (!/^[1-9]\d{0,4}$/.test(portText) || port > 65535) fail("pair code port must be an integer 1..65535");
  return { selfId: checkId(selfId, "pair code selfId"), host: checkHost(host, "pair code host"), port, secret: checkSecret(secret) };
}

export function formatPairCode(selfId: string, host: string, port: number, secret: string): string {
  checkId(selfId, "pair code selfId");
  checkHost(host, "pair code host");
  checkPort(port, "pair code port");
  checkSecret(secret);
  return `peerbus1:${selfId}:${host}:${port}:${secret}`;
}
