import { createHash, randomUUID, timingSafeEqual } from "node:crypto";
import { lstat, mkdir, open, readdir, rename, rm, statfs, type FileHandle } from "node:fs/promises";
import { dirname, join } from "node:path";
import { PeerBusError, type PeerBusCode } from "../protocol/errors.ts";
import type { Envelope } from "../protocol/envelope.ts";
import { BLOB_CHUNK_BYTES, BLOB_QUOTA_PER_PEER, BLOB_QUOTA_TOTAL, MAX_BLOB_BYTES } from "../protocol/limits.ts";

const SHA256 = /^[0-9a-f]{64}$/;

export interface BlobLimits {
  readonly maxBytes: number;
  readonly chunkBytes: number;
  readonly quotaPerPeer: number;
  readonly quotaTotal: number;
}

interface BlobEntry {
  readonly size: number;
  readonly peer: string | null;
  readonly used: number;
}

interface Staged {
  readonly tmp: string;
  readonly sha256: string;
  readonly size: number;
  readonly over: boolean;
}

export class BlobStore {
  private readonly root: string;
  private readonly limits: BlobLimits;
  private readonly entries = new Map<string, BlobEntry>();
  private readonly pins = new Map<string, Set<string>>();
  private tick = 0;
  private indexed = false;

  constructor(root: string, limits: Partial<BlobLimits> = {}) {
    this.root = join(root, "blobs");
    this.limits = {
      maxBytes: limits.maxBytes ?? MAX_BLOB_BYTES,
      chunkBytes: limits.chunkBytes ?? BLOB_CHUNK_BYTES,
      quotaPerPeer: limits.quotaPerPeer ?? BLOB_QUOTA_PER_PEER,
      quotaTotal: limits.quotaTotal ?? BLOB_QUOTA_TOTAL,
    };
  }

  /** A peer-supplied digest is the only thing that ever becomes a path component, and only after this check. */
  pathFor(sha256: string): string {
    const digest = this.check(sha256);
    return join(this.root, digest.slice(0, 2), digest);
  }

  async has(sha256: string): Promise<boolean> {
    const digest = this.check(sha256);
    await this.index();
    return this.entries.has(digest);
  }

  async putFile(path: string): Promise<{ sha256: string; size: number }> {
    const before = await lstat(path);
    if (!before.isFile()) throw new PeerBusError("blob_unauthorized", "not a regular file");
    if (before.size > this.limits.maxBytes) throw new PeerBusError("blob_too_large");
    const handle = await open(path, "r");
    let staged: Staged;
    try {
      staged = await this.stage(this.chunks(handle), this.limits.maxBytes);
    } finally {
      await handle.close();
    }
    // The file may have grown between the lstat above and the last read; the streamed byte count is authoritative.
    if (staged.over) {
      await rm(staged.tmp, { force: true });
      throw new PeerBusError("blob_too_large");
    }
    await this.publish(staged, null);
    return { sha256: staged.sha256, size: staged.size };
  }

  async receive(sha256: string, size: number, source: AsyncIterable<Uint8Array>, peerId: string): Promise<string> {
    const digest = this.check(sha256);
    await this.index();
    const published = this.entries.has(digest) ? this.pathFor(digest) : undefined;
    if (published !== undefined) {
      await this.drain(source, size);
      return published;
    }
    const caps: readonly { max: number; code: PeerBusCode }[] = [
      { max: size, code: "blob_too_large" },
      { max: this.limits.maxBytes, code: "blob_too_large" },
      { max: this.limits.quotaPerPeer - this.peerBytes(peerId), code: "blob_quota" },
      { max: this.limits.quotaTotal - this.totalBytes(), code: "blob_quota" },
    ];
    const tightest = caps.reduce((a, b) => (b.max < a.max ? b : a));
    const staged = await this.stage(source, tightest.max);
    if (staged.over) {
      await rm(staged.tmp, { force: true });
      throw new PeerBusError(tightest.code);
    }
    const actual = Buffer.from(staged.sha256, "hex");
    if (staged.size !== size || !timingSafeEqual(actual, Buffer.from(digest, "hex"))) {
      await rm(staged.tmp, { force: true });
      throw new PeerBusError("blob_corrupt");
    }
    return this.publish(staged, peerId);
  }

  /** Authorization is per envelope: the envelope must carry this digest and name this peer as sender or recipient. */
  async authorize(
    envelopeId: string,
    sha256: string,
    peerId: string,
    lookup: (id: string) => Promise<Envelope | undefined>,
  ): Promise<void> {
    const envelope = await lookup(envelopeId);
    const blob = envelope?.blob;
    if (!envelope || !blob || blob.sha256 !== sha256 || (peerId !== envelope.from && peerId !== envelope.to)) {
      throw new PeerBusError("blob_unauthorized");
    }
  }

  pin(sha256: string, envelopeId: string): void {
    let ids = this.pins.get(sha256);
    if (!ids) {
      ids = new Set();
      this.pins.set(sha256, ids);
    }
    ids.add(envelopeId);
  }

  unpin(sha256: string, envelopeId: string): void {
    const ids = this.pins.get(sha256);
    if (!ids) return;
    ids.delete(envelopeId);
    if (ids.size === 0) this.pins.delete(sha256);
  }

  /** `nowMs` is the caller's clock reading, kept in the signature for the daemon's scheduler. */
  async gc(nowMs: number): Promise<number> {
    void nowMs;
    await this.index();
    let remaining = this.totalBytes();
    if (remaining <= this.limits.quotaTotal) return 0;
    const collectable = [...this.entries]
      .filter(([sha256]) => !this.isPinned(sha256))
      .sort(([, a], [, b]) => a.used - b.used);
    let removed = 0;
    for (const [sha256, entry] of collectable) {
      if (remaining <= this.limits.quotaTotal) break;
      await rm(this.pathFor(sha256), { force: true });
      this.entries.delete(sha256);
      this.pins.delete(sha256);
      remaining -= entry.size;
      removed += 1;
    }
    return removed;
  }

  async freeSpace(): Promise<number> {
    await this.index();
    const stats = await statfs(this.root);
    return stats.bavail * stats.bsize;
  }

  /** Seam for tests: the chunk source of `putFile`, overridable to simulate a file growing mid-read. */
  protected async *chunks(handle: FileHandle): AsyncGenerator<Uint8Array> {
    const buffer = Buffer.allocUnsafe(this.limits.chunkBytes);
    for (;;) {
      const { bytesRead } = await handle.read(buffer, 0, buffer.length, null);
      if (bytesRead === 0) return;
      yield buffer.subarray(0, bytesRead);
    }
  }

  private check(sha256: string): string {
    if (!SHA256.test(sha256)) throw new PeerBusError("bad_envelope", "invalid sha256");
    return sha256;
  }

  /** Quota and gc must see blobs published by an earlier daemon run, so the first pass adopts what is on disk. */
  private async index(): Promise<void> {
    if (this.indexed) return;
    await mkdir(this.root, { recursive: true, mode: 0o700 });
    this.indexed = true;
    const prefixes = await readdir(this.root, { withFileTypes: true });
    for (const prefix of prefixes) {
      if (!prefix.isDirectory() || !/^[0-9a-f]{2}$/.test(prefix.name)) continue;
      const names = await readdir(join(this.root, prefix.name));
      for (const sha256 of names) {
        if (!SHA256.test(sha256) || this.entries.has(sha256)) continue;
        const { size } = await lstat(join(this.root, prefix.name, sha256));
        this.entries.set(sha256, { size, peer: null, used: ++this.tick });
      }
    }
  }

  private async stage(source: AsyncIterable<Uint8Array>, budget: number): Promise<Staged> {
    const tmp = join(this.root, "tmp", randomUUID());
    await mkdir(join(this.root, "tmp"), { recursive: true, mode: 0o700 });
    const hash = createHash("sha256");
    const out = await open(tmp, "wx", 0o600);
    let size = 0;
    let over = false;
    try {
      for await (const chunk of source) {
        size += chunk.length;
        if (size > budget) {
          over = true;
          break;
        }
        hash.update(chunk);
        await out.write(chunk);
      }
      await out.sync();
    } catch (error) {
      await rm(tmp, { force: true });
      throw error;
    } finally {
      await out.close();
    }
    return { tmp, sha256: hash.digest("hex"), size, over };
  }

  private async drain(source: AsyncIterable<Uint8Array>, size: number): Promise<void> {
    let seen = 0;
    for await (const chunk of source) {
      seen += chunk.length;
      if (seen > size) throw new PeerBusError("blob_too_large");
    }
  }

  private async publish(staged: Staged, peer: string | null): Promise<string> {
    const target = this.pathFor(staged.sha256);
    await mkdir(dirname(target), { recursive: true, mode: 0o700 });
    await rename(staged.tmp, target);
    this.entries.set(staged.sha256, { size: staged.size, peer, used: ++this.tick });
    return target;
  }

  private isPinned(sha256: string): boolean {
    return (this.pins.get(sha256)?.size ?? 0) > 0;
  }

  private peerBytes(peer: string): number {
    let total = 0;
    for (const entry of this.entries.values()) if (entry.peer === peer) total += entry.size;
    return total;
  }

  private totalBytes(): number {
    let total = 0;
    for (const entry of this.entries.values()) total += entry.size;
    return total;
  }
}
