import { closeSync, createReadStream, mkdirSync, openSync } from "node:fs";
import { open } from "node:fs/promises";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { DEDUP_MAX, DEDUP_TTL_MS } from "../protocol/limits.ts";

export interface DedupLimits {
  readonly max?: number;
  readonly ttlMs?: number;
}

/** Creates the file when missing so that reads never race a first append. */
export function touchFile(path: string): void {
  closeSync(openSync(path, "a", 0o600));
}

/** Shared with spool.ts: both journals are JSONL read through the same line reader. */
export async function* readLines(path: string): AsyncGenerator<string> {
  const stream = createReadStream(path, { encoding: "utf8" });
  try {
    for await (const line of createInterface({ input: stream, crlfDelay: Infinity })) yield line;
  } finally {
    stream.destroy();
  }
}

/** Appends one record and returns only after the bytes reached the disk. */
export async function appendDurable(path: string, data: string): Promise<void> {
  const handle = await open(path, "a", 0o600);
  try {
    await handle.write(data);
    await handle.sync();
  } finally {
    await handle.close();
  }
}

export function parseRecord(line: string): Record<string, unknown> | undefined {
  let value: unknown;
  try {
    value = JSON.parse(line);
  } catch {
    return undefined;
  }
  if (typeof value !== "object" || value === null) return undefined;
  return value as Record<string, unknown>;
}

interface SeenRecord {
  id: string;
  receivedAt: number;
}

function parseSeen(line: string): SeenRecord | undefined {
  const record = parseRecord(line);
  if (record === undefined) return undefined;
  const id = record["id"];
  const receivedAt = record["receivedAt"];
  if (typeof id !== "string" || typeof receivedAt !== "number" || !Number.isFinite(receivedAt)) {
    return undefined;
  }
  return { id, receivedAt };
}

/** Durable replay defence: an id is remembered only after its line reached the disk. */
export class Dedup {
  malformed = 0;
  readonly #path: string;
  readonly #max: number;
  readonly #ttlMs: number;
  #seen = new Map<string, number>();

  constructor(root: string, limits: DedupLimits = {}) {
    const dir = join(root, "spool");
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    this.#path = join(dir, "seen.jsonl");
    touchFile(this.#path);
    this.#max = limits.max ?? DEDUP_MAX;
    this.#ttlMs = limits.ttlMs ?? DEDUP_TTL_MS;
  }

  get size(): number {
    return this.#seen.size;
  }

  has(id: string): boolean {
    return this.#seen.has(id);
  }

  async append(id: string, kind: string, nowMs: number): Promise<boolean> {
    if (this.#seen.has(id)) return false;
    await appendDurable(this.#path, `${JSON.stringify({ id, kind, receivedAt: nowMs })}\n`);
    this.#seen.set(id, nowMs);
    this.#evict();
    return true;
  }

  async load(nowMs: number): Promise<void> {
    const seen = new Map<string, number>();
    let malformed = 0;
    for await (const line of readLines(this.#path)) {
      const record = parseSeen(line);
      if (record === undefined) {
        malformed += 1;
        continue;
      }
      seen.set(record.id, record.receivedAt);
    }
    this.malformed = malformed;
    const kept = [...seen]
      .filter(([, receivedAt]) => nowMs - receivedAt <= this.#ttlMs)
      .sort((a, b) => b[1] - a[1])
      .slice(0, this.#max);
    this.#seen = new Map(kept);
  }

  #evict(): void {
    if (this.#seen.size <= this.#max) return;
    let oldestId = "";
    let oldestAt = Number.POSITIVE_INFINITY;
    for (const [id, receivedAt] of this.#seen) {
      if (receivedAt < oldestAt) {
        oldestAt = receivedAt;
        oldestId = id;
      }
    }
    this.#seen.delete(oldestId);
  }
}
