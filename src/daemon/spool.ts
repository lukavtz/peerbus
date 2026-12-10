import { mkdirSync } from "node:fs";
import { open, readdir, rename, stat } from "node:fs/promises";
import { join } from "node:path";
import type { Envelope } from "../protocol/envelope.ts";
import { PeerBusError } from "../protocol/errors.ts";
import { MAX_UNDELIVERED, SPOOL_COMPACT_BYTES, SPOOL_MAX_BYTES } from "../protocol/limits.ts";
import { appendDurable, parseRecord, readLines, touchFile, type Dedup } from "./dedup.ts";

export interface SpoolLimits {
  readonly maxUndelivered?: number;
  readonly maxBytes?: number;
  readonly compactBytes?: number;
}

const KEEP_DELIVERED = 1000;

interface Entry {
  readonly id: string;
  readonly receivedAt: number;
  readonly envelope: Envelope;
  delivered: boolean;
}

function parseInbox(line: string): Entry | undefined {
  const record = parseRecord(line);
  if (record === undefined) return undefined;
  const id = record["id"];
  const receivedAt = record["receivedAt"];
  const envelope = record["envelope"];
  if (
    typeof id !== "string" ||
    typeof receivedAt !== "number" ||
    typeof envelope !== "object" ||
    envelope === null
  ) {
    return undefined;
  }
  return { id, receivedAt, envelope: envelope as Envelope, delivered: false };
}

/**
 * Durable mailbox: `inbox.jsonl` is the arrival journal, `delivered.jsonl` the read receipts.
 * The journals stay the source of truth; the in-memory index is built once and updated in step.
 */
export class Spool {
  readonly #dir: string;
  readonly #inbox: string;
  readonly #delivered: string;
  readonly #dedup: Dedup;
  readonly #maxUndelivered: number;
  readonly #maxBytes: number;
  readonly #compactBytes: number;
  #entries: Entry[] | undefined;
  #indexing: Promise<Entry[]> | undefined;
  #byId = new Map<string, Entry>();
  #scanned = 0;
  /** id → outcome of the append that claimed it, from the dedup line to the inbox line. */
  #inflight = new Map<string, Promise<{ duplicate: boolean }>>();

  constructor(root: string, dedup: Dedup, limits: SpoolLimits = {}) {
    this.#dir = join(root, "spool");
    mkdirSync(this.#dir, { recursive: true, mode: 0o700 });
    this.#inbox = join(this.#dir, "inbox.jsonl");
    this.#delivered = join(this.#dir, "delivered.jsonl");
    touchFile(this.#inbox);
    touchFile(this.#delivered);
    this.#dedup = dedup;
    this.#maxUndelivered = limits.maxUndelivered ?? MAX_UNDELIVERED;
    this.#maxBytes = limits.maxBytes ?? SPOOL_MAX_BYTES;
    this.#compactBytes = limits.compactBytes ?? SPOOL_COMPACT_BYTES;
  }

  async append(env: Envelope, nowMs: number): Promise<{ duplicate: boolean }> {
    // The index reconciles the dedup set against what was stored, so it comes before the fast path.
    const entries = await this.#index();
    // No await from the lookup to the claim: a second append must see the first one's claim, not miss it.
    const winner = this.#inflight.get(env.id);
    // A claim is not a stored envelope: mirror the append holding this id, and take our own turn when it failed.
    if (winner !== undefined) {
      if (await winner.then(() => true, () => false)) return { duplicate: true };
      return this.append(env, nowMs);
    }
    // Seen, or already in the journal with its dedup line torn away: either way it is stored.
    if (this.#dedup.has(env.id) || this.#byId.has(env.id)) return { duplicate: true };
    const claim = this.#store(env, entries, nowMs).finally(() => this.#inflight.delete(env.id));
    this.#inflight.set(env.id, claim);
    return claim;
  }

  async #store(env: Envelope, entries: Entry[], nowMs: number): Promise<{ duplicate: boolean }> {
    let unread = 0;
    for (const entry of entries) if (!entry.delivered) unread += 1;
    if (unread >= this.#maxUndelivered || (await this.#dirBytes()) > this.#maxBytes) {
      throw new PeerBusError("spool_full");
    }
    // Dedup.append claims the id synchronously, so a concurrent append of the same id loses here.
    if (!(await this.#dedup.append(env.id, env.kind, nowMs))) return { duplicate: true };
    try {
      await appendDurable(this.#inbox, `${JSON.stringify({ id: env.id, receivedAt: nowMs, envelope: env })}\n`);
    } catch (error) {
      // Nothing reached inbox.jsonl, so a retry of this id must be stored instead of acked as a duplicate.
      await this.#dedup.forget(env.id);
      throw error;
    }
    const entry: Entry = { id: env.id, receivedAt: nowMs, envelope: env, delivered: false };
    entries.push(entry);
    this.#byId.set(entry.id, entry);
    this.#scanned += 1;
    return { duplicate: false };
  }

  async undelivered(limit: number): Promise<{ items: Envelope[]; scanned: number; truncated: boolean }> {
    const entries = await this.#index();
    const items: Envelope[] = [];
    let truncated = false;
    for (const entry of entries) {
      if (entry.delivered) continue;
      if (items.length < limit) items.push(entry.envelope);
      else {
        truncated = true;
        break;
      }
    }
    return { items, scanned: this.#scanned, truncated };
  }

  async find(id: string): Promise<Envelope | undefined> {
    await this.#index();
    return this.#byId.get(id)?.envelope;
  }

  async markDelivered(ids: readonly string[], sessionId: string, nowMs: number): Promise<void> {
    await this.#index();
    const lines = ids.map((id) => `${JSON.stringify({ id, deliveredAt: nowMs, sessionId })}\n`).join("");
    await appendDurable(this.#delivered, lines);
    for (const id of ids) {
      const entry = this.#byId.get(id);
      if (entry !== undefined) entry.delivered = true;
    }
  }

  async compact(nowMs: number): Promise<boolean> {
    const entries = await this.#index();
    const { size } = await stat(this.#inbox);
    if (size <= this.#compactBytes) return false;
    const kept = [
      ...entries.filter((entry) => !entry.delivered),
      ...entries.filter((entry) => entry.delivered).slice(-KEEP_DELIVERED),
    ];
    const data = kept
      .map((entry) => `${JSON.stringify({ id: entry.id, receivedAt: entry.receivedAt, envelope: entry.envelope })}\n`)
      .join("");
    const tmp = `${this.#inbox}.tmp`;
    const handle = await open(tmp, "w", 0o600);
    try {
      await handle.write(data);
      await handle.sync();
    } finally {
      await handle.close();
    }
    await rename(tmp, this.#inbox);
    this.#entries = kept;
    this.#byId = new Map(kept.map((entry) => [entry.id, entry]));
    this.#scanned = kept.length;
    return true;
  }

  /** Reads both journals once; every later mutation is applied to the cached index. */
  async #index(): Promise<Entry[]> {
    if (this.#entries !== undefined) return this.#entries;
    // Concurrent callers share one build: two passes would each reconcile the dedup set.
    this.#indexing ??= this.#build().finally(() => (this.#indexing = undefined));
    return this.#indexing;
  }

  async #build(): Promise<Entry[]> {
    const delivered = await this.#deliveredIds();
    const entries: Entry[] = [];
    const byId = new Map<string, Entry>();
    let scanned = 0;
    for await (const line of readLines(this.#inbox)) {
      scanned += 1;
      const record = parseInbox(line);
      if (record === undefined) continue;
      // One envelope per id: a journal line repeated by a crash must never be injected twice.
      if (byId.has(record.id)) continue;
      record.delivered = delivered.has(record.id);
      entries.push(record);
      byId.set(record.id, record);
    }
    this.#entries = entries;
    this.#byId = byId;
    this.#scanned = scanned;
    // A crash between the two fsyncs leaves an id durably seen with nothing stored; without this the
    // sender's retry would be acked as a duplicate and the envelope lost for good. A delivery receipt
    // proves the envelope was stored, so compaction dropping its journal line keeps the dedup entry.
    for (const id of this.#dedup.ids()) {
      if (!byId.has(id) && !delivered.has(id)) await this.#dedup.forget(id);
    }
    return entries;
  }

  async #deliveredIds(): Promise<Set<string>> {
    const ids = new Set<string>();
    for await (const line of readLines(this.#delivered)) {
      const id = parseRecord(line)?.["id"];
      if (typeof id === "string") ids.add(id);
    }
    return ids;
  }

  async #dirBytes(): Promise<number> {
    let total = 0;
    for (const name of await readdir(this.#dir)) total += (await stat(join(this.#dir, name))).size;
    return total;
  }
}
