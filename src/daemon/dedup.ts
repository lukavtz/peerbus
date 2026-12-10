import { closeSync, createReadStream, mkdirSync, openSync } from "node:fs";
import { open } from "node:fs/promises";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { DEDUP_MAX, DEDUP_TTL_MS } from "../protocol/limits.ts";

export type DurableWriter = (path: string, data: string) => Promise<void>;

export interface DedupLimits {
  readonly max?: number;
  readonly ttlMs?: number;
  /** Test seam: replaces the fsync-ing append. */
  readonly write?: DurableWriter;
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

/** Durable replay defence: an id is claimed synchronously and kept only once its line reached the disk. */
export class Dedup {
  malformed = 0;
  readonly #path: string;
  readonly #max: number;
  readonly #ttlMs: number;
  readonly #write: DurableWriter;
  /** Only ids whose line reached the disk; a claim in flight lives in `#inflight` until then. */
  #seen = new Map<string, number>();
  /** id → outcome of the append that claimed it: true once durable, false when its write failed. */
  #inflight = new Map<string, Promise<boolean>>();

  constructor(root: string, limits: DedupLimits = {}) {
    const dir = join(root, "spool");
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    this.#path = join(dir, "seen.jsonl");
    touchFile(this.#path);
    this.#max = limits.max ?? DEDUP_MAX;
    this.#ttlMs = limits.ttlMs ?? DEDUP_TTL_MS;
    this.#write = limits.write ?? appendDurable;
  }

  get size(): number {
    return this.#seen.size;
  }

  has(id: string): boolean {
    return this.#seen.has(id);
  }

  /**
   * Durably drops a claim whose envelope never reached the spool, so the sender's retry is stored instead of
   * acked as a duplicate. Append-only on purpose: rewriting the journal would race concurrent appends.
   */
  async forget(id: string): Promise<void> {
    this.#seen.delete(id);
    await this.#write(this.#path, `${JSON.stringify({ id, released: true })}\n`);
  }

  /** Every id whose line reached the disk; the spool reconciles them against what it actually stored. */
  ids(): string[] {
    return [...this.#seen.keys()];
  }

  async append(id: string, kind: string, nowMs: number): Promise<boolean> {
    if (this.#seen.has(id)) return false;
    const winner = this.#inflight.get(id);
    // A claim is not a durable record: mirror the winner, and take our own turn when its write failed.
    if (winner !== undefined) return (await winner.catch(() => false)) ? false : this.append(id, kind, nowMs);
    // Claimed before the first await: a concurrent append of the same id must lose here, not after the write.
    // The entry is dropped before the waiters resume, so a retry never mirrors a settled claim.
    const claim = this.#store(id, kind, nowMs).finally(() => this.#inflight.delete(id));
    this.#inflight.set(id, claim);
    return claim;
  }

  async #store(id: string, kind: string, nowMs: number): Promise<boolean> {
    await this.#write(this.#path, `${JSON.stringify({ id, kind, receivedAt: nowMs })}\n`);
    this.#seen.set(id, nowMs);
    this.#evict();
    return true;
  }

  async load(nowMs: number): Promise<void> {
    const seen = new Map<string, number>();
    let malformed = 0;
    for await (const line of readLines(this.#path)) {
      const record = parseRecord(line);
      const id = record?.["id"];
      if (typeof id !== "string") {
        malformed += 1;
        continue;
      }
      if (record?.["released"] === true) {
        seen.delete(id);
        continue;
      }
      const receivedAt = record?.["receivedAt"];
      if (typeof receivedAt !== "number" || !Number.isFinite(receivedAt)) {
        malformed += 1;
        continue;
      }
      seen.set(id, receivedAt);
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
