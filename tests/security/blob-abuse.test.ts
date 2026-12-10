import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readdir, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { BlobStore } from "../../src/daemon/blobs.ts";
import { Dedup } from "../../src/daemon/dedup.ts";
import { Spool } from "../../src/daemon/spool.ts";
import type { Envelope } from "../../src/protocol/envelope.ts";
import { PeerBusError, type PeerBusCode } from "../../src/protocol/errors.ts";

const digest = (bytes: Uint8Array): string => createHash("sha256").update(bytes).digest("hex");

async function* once(bytes: Uint8Array): AsyncGenerator<Uint8Array> {
  yield bytes;
}

async function* chunksOf(bytes: Buffer, size: number): AsyncGenerator<Uint8Array> {
  for (let offset = 0; offset < bytes.byteLength; offset += size) yield bytes.subarray(offset, offset + size);
}

async function code(promise: Promise<unknown>): Promise<PeerBusCode> {
  try {
    await promise;
  } catch (error) {
    expect(error).toBeInstanceOf(PeerBusError);
    return (error as PeerBusError).code;
  }
  throw new Error("expected a PeerBusError");
}

function envelope(over: Partial<Envelope> = {}): Envelope {
  return { id: "e1", kind: "say", from: "alice", to: "bob", agent: "main", hop: 0, ...over };
}

const published = (root: string, sha256: string): string => join(root, "blobs", sha256.slice(0, 2), sha256);
const tmpDir = (root: string): string => join(root, "blobs", "tmp");

/** Every path under `dir`, relative to it and sorted, so a name planted anywhere in the tree shows up. */
async function tree(dir: string, prefix = ""): Promise<string[]> {
  const found: string[] = [];
  for (const entry of await readdir(dir, { withFileTypes: true })) {
    const relative = prefix === "" ? entry.name : `${prefix}/${entry.name}`;
    found.push(relative);
    if (entry.isDirectory()) found.push(...(await tree(join(dir, entry.name), relative)));
  }
  // readdir order is filesystem-dependent (NTFS vs ext4), so nothing here compares a raw listing.
  return found.sort();
}

let root = "";
let store!: BlobStore;
let spool!: Spool;

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), "peerbus-sec-blob-"));
  const dedup = new Dedup(root);
  await dedup.load(0);
  spool = new Spool(root, dedup);
  store = new BlobStore(root);
});

afterEach(async () => {
  await rm(root, { recursive: true, force: true });
});

describe("blob abuse", () => {
  test("pathFor refuses a traversal, a non-hex digest and an empty string", () => {
    for (const bad of ["../../etc/passwd", "z".repeat(64), "", `${"a".repeat(63)}/`, digest(Buffer.from("x")).toUpperCase()]) {
      expect(() => store.pathFor(bad)).toThrow(PeerBusError);
    }
    // The only path the store ever builds comes from a validated digest.
    const sha = digest(Buffer.from("x"));
    expect(store.pathFor(sha)).toBe(published(root, sha));
    expect(store.pathFor(sha).includes("..")).toBe(false);
  });

  test("putFile on a symlink is refused and the target is never read", async () => {
    const secret = join(root, "id_rsa");
    await writeFile(secret, "PRIVATE KEY");
    const link = join(root, "link");
    try {
      await symlink(secret, link, "file");
    } catch {
      // Unprivileged Windows has no file symlinks; a junction to a directory still reads as a symlink to lstat.
      await mkdir(join(root, "target-dir"));
      const made = Bun.spawnSync(["cmd", "/c", "mklink", "/J", link, join(root, "target-dir")]);
      expect(made.exitCode).toBe(0);
    }
    expect(await code(store.putFile(link))).toBe("blob_unauthorized");
    // The refusal happens before any file is opened, so the store holds nothing at all.
    expect((await readdir(join(root, "blobs")).catch(() => [])).sort()).toEqual([]);
  });

  test("putFile on a directory is refused", async () => {
    const dir = join(root, "dir");
    await mkdir(dir);
    expect(await code(store.putFile(dir))).toBe("blob_unauthorized");
    expect((await readdir(join(root, "blobs")).catch(() => [])).sort()).toEqual([]);
  });

  test("receive refuses a stream longer than the declared size and leaves nothing behind", async () => {
    const bytes = Buffer.alloc(64, 7);
    const sha = digest(bytes);
    expect(await code(store.receive(sha, 32, chunksOf(bytes, 8), "alice"))).toBe("blob_too_large");
    expect(await store.has(sha)).toBe(false);
    expect((await readdir(tmpDir(root))).sort()).toEqual([]);
  });

  test("receive refuses a digest mismatch and publishes nothing", async () => {
    const bytes = Buffer.from("honest payload");
    const sha = digest(bytes);
    const flipped = Buffer.from(bytes);
    flipped[0] = flipped[0]! ^ 0xff;
    expect(await code(store.receive(sha, bytes.length, once(flipped), "alice"))).toBe("blob_corrupt");
    expect(await store.has(sha)).toBe(false);
    expect((await readdir(tmpDir(root))).sort()).toEqual([]);
    // The same digest with the honest bytes is accepted afterwards, so nothing was poisoned.
    expect(await store.receive(sha, bytes.length, once(bytes), "alice")).toBe(published(root, sha));
    expect(await Bun.file(published(root, sha)).bytes()).toEqual(bytes);
  });

  test("receive refuses a stream that exceeds the per-peer quota", async () => {
    const quotaStore = new BlobStore(root, { quotaPerPeer: 8, chunkBytes: 4 });
    const first = Buffer.alloc(6, 1);
    await quotaStore.receive(digest(first), first.byteLength, once(first), "alice");
    const second = Buffer.alloc(6, 2);
    expect(await code(quotaStore.receive(digest(second), second.byteLength, once(second), "alice"))).toBe("blob_quota");
    expect(await quotaStore.has(digest(second))).toBe(false);
    expect((await readdir(tmpDir(root))).sort()).toEqual([]);
    // Another peer has its own quota.
    expect(await quotaStore.receive(digest(second), second.byteLength, once(second), "bob")).toBe(published(root, digest(second)));
  });

  test("a fetch for an envelope the requester is not part of is refused", async () => {
    const bytes = Buffer.from("payload");
    const sha = digest(bytes);
    await spool.append(envelope({ id: "e2", from: "alice", to: "bob", blob: { sha256: sha, size: bytes.length, name: "n" } }), 1_000);
    const lookup = (id: string): Promise<Envelope | undefined> => spool.find(id);
    expect(await code(store.authorize("e2", sha, "mallory", lookup))).toBe("blob_unauthorized");
    expect(await code(store.authorize("missing", sha, "alice", lookup))).toBe("blob_unauthorized");
    await store.authorize("e2", sha, "alice", lookup);
    await store.authorize("e2", sha, "bob", lookup);
  });

  test("a fetch naming a different digest than the envelope carries is refused", async () => {
    const bytes = Buffer.from("payload");
    const sha = digest(bytes);
    await spool.append(envelope({ id: "e3", from: "alice", to: "bob", blob: { sha256: sha, size: bytes.length, name: "n" } }), 1_000);
    const other = digest(Buffer.from("other payload"));
    const lookup = (id: string): Promise<Envelope | undefined> => spool.find(id);
    expect(await code(store.authorize("e3", other, "alice", lookup))).toBe("blob_unauthorized");
    // An envelope without a blob authorizes nothing at all.
    await spool.append(envelope({ id: "e4", from: "alice", to: "bob" }), 1_000);
    expect(await code(store.authorize("e4", sha, "alice", lookup))).toBe("blob_unauthorized");
  });

  test("a blob name of ../../.ssh/authorized_keys never becomes a path", async () => {
    const bytes = Buffer.from("payload bytes");
    const sha = digest(bytes);
    const name = "../../.ssh/authorized_keys";
    await store.receive(sha, bytes.byteLength, once(bytes), "alice");
    const env = envelope({ id: "e5", from: "alice", to: "bob", blob: { sha256: sha, size: bytes.byteLength, name } });
    await spool.append(env, 1_000);

    // The path is built from the validated digest alone, inside the store.
    const path = store.pathFor(env.blob!.sha256);
    expect(path).toBe(published(root, sha));
    expect(path.startsWith(root)).toBe(true);
    expect(await Bun.file(path).bytes()).toEqual(bytes);
    expect((await readdir(join(root, "blobs", sha.slice(0, 2)))).sort()).toEqual([sha]);

    // Nothing anywhere under the root carries the peer's name, a traversal or a path separator of it.
    const entries = await tree(root);
    for (const entry of entries) {
      expect(entry).not.toContain("authorized_keys");
      expect(entry).not.toContain("..");
      expect(entry).not.toContain(".ssh");
      expect(entry).not.toContain(name);
    }
    // Every entry is one the store or the spool builds itself: a two-hex prefix, a digest, or a journal.
    for (const entry of entries) {
      expect(entry).toMatch(/^(blobs|blobs\/tmp|blobs\/[0-9a-f]{2}|blobs\/[0-9a-f]{2}\/[0-9a-f]{64}|spool|spool\/(inbox|delivered|seen)\.jsonl)$/);
    }
  });
});
