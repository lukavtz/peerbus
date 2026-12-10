import { afterEach, beforeEach, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readdir, rm, stat, symlink, writeFile, type FileHandle } from "node:fs/promises";
import { tmpdir } from "node:os";
import { isAbsolute, join } from "node:path";
import { BlobStore } from "../../../src/daemon/blobs.ts";
import type { Envelope } from "../../../src/protocol/envelope.ts";
import { PeerBusError } from "../../../src/protocol/errors.ts";

const digest = (bytes: Uint8Array): string => createHash("sha256").update(bytes).digest("hex");

async function* once(bytes: Uint8Array): AsyncGenerator<Uint8Array> {
  yield bytes;
}

async function code(promise: Promise<unknown>): Promise<string> {
  try {
    await promise;
  } catch (error) {
    if (error instanceof PeerBusError) return error.code;
    throw error;
  }
  throw new Error("expected a PeerBusError");
}

function envelope(over: Partial<Envelope> = {}): Envelope {
  return { id: "e1", kind: "say", from: "alice", to: "bob", agent: "main", hop: 0, ...over };
}

const tmpDir = (root: string): string => join(root, "blobs", "tmp");
const published = (root: string, sha256: string): string => join(root, "blobs", sha256.slice(0, 2), sha256);

let root: string;

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), "peerbus-blobs-"));
});

afterEach(async () => {
  await rm(root, { recursive: true, force: true });
});

/** Seam: bytes that appear in the stream after `putFile`'s lstat size check, i.e. a file that grew mid-read. */
class GrowingStore extends BlobStore {
  protected override async *chunks(handle: FileHandle): AsyncGenerator<Uint8Array> {
    yield* super.chunks(handle);
    yield Buffer.alloc(64, 1);
  }
}

test("putFile and receive agree on the digest and both are visible to has", async () => {
  const bytes = Buffer.from("payload".repeat(1000));
  const store = new BlobStore(root, { chunkBytes: 512 });
  const file = join(root, "source.bin");
  await writeFile(file, bytes);

  expect(await store.has(digest(bytes))).toBe(false);
  const put = await store.putFile(file);
  expect(put).toEqual({ sha256: digest(bytes), size: bytes.length });
  expect(await store.has(put.sha256)).toBe(true);

  const other = new BlobStore(root, { chunkBytes: 512 });
  const path = await other.receive(put.sha256, bytes.length, once(bytes), "alice");
  expect(isAbsolute(path)).toBe(true);
  expect(path).toBe(store.pathFor(put.sha256));
  expect(await other.has(put.sha256)).toBe(true);
  expect(await Bun.file(path).bytes()).toEqual(bytes);
});

test("putFile rejects a directory, a symlink and a file past the size limit", async () => {
  const store = new BlobStore(root, { maxBytes: 16 });
  const dir = join(root, "dir");
  await mkdir(dir);

  const target = join(root, "target");
  await writeFile(target, "payload");
  const link = join(root, "link");
  try {
    await symlink(target, link, "file");
  } catch {
    // Unprivileged Windows has no file symlinks; a junction still reads as a symbolic link to lstat.
    const made = Bun.spawnSync(["cmd", "/c", "mklink", "/J", link, dir]);
    expect(made.exitCode).toBe(0);
  }

  const big = join(root, "big.bin");
  await writeFile(big, Buffer.alloc(32));

  expect(await code(store.putFile(dir))).toBe("blob_unauthorized");
  expect(await code(store.putFile(link))).toBe("blob_unauthorized");
  expect(await code(store.putFile(big))).toBe("blob_too_large");
});

test("putFile refuses a file that grew after the first size check", async () => {
  const store = new GrowingStore(root, { maxBytes: 16, chunkBytes: 4 });
  const file = join(root, "growing.bin");
  await writeFile(file, Buffer.alloc(8));

  expect(await code(store.putFile(file))).toBe("blob_too_large");
  expect(await readdir(tmpDir(root))).toEqual([]);
  expect(await readdir(join(root, "blobs"))).toEqual(["tmp"]);
});

test("pathFor builds every path itself and rejects anything that is not a digest", async () => {
  const store = new BlobStore(root);
  const sha = digest(Buffer.from("x"));
  expect(store.pathFor(sha)).toBe(published(root, sha));

  for (const bad of ["../../etc/passwd", "z".repeat(64), "", sha.toUpperCase(), `${sha}0`, `${sha.slice(0, 63)}/`]) {
    expect(() => store.pathFor(bad)).toThrow(PeerBusError);
    expect(await code(store.has(bad))).toBe("bad_envelope");
    expect(await code(store.receive(bad, 1, once(Buffer.from("x")), "alice"))).toBe("bad_envelope");
  }
});

test("receive refuses a stream longer than the declared size", async () => {
  const store = new BlobStore(root);
  const bytes = Buffer.alloc(64, 7);
  const sha = digest(bytes);

  expect(await code(store.receive(sha, 32, once(bytes), "alice"))).toBe("blob_too_large");
  expect(await store.has(sha)).toBe(false);
  expect(await readdir(tmpDir(root))).toEqual([]);
});

test("receive refuses a corrupted stream and leaves nothing behind", async () => {
  const store = new BlobStore(root);
  const bytes = Buffer.from("honest payload");
  const sha = digest(bytes);
  const flipped = Buffer.from(bytes);
  flipped[0] = flipped[0]! ^ 0xff;

  expect(await code(store.receive(sha, bytes.length, once(flipped), "alice"))).toBe("blob_corrupt");
  expect(await store.has(sha)).toBe(false);
  expect(await readdir(tmpDir(root))).toEqual([]);

  const short = bytes.subarray(0, 4);
  expect(await code(store.receive(sha, bytes.length, once(short), "alice"))).toBe("blob_corrupt");
  expect(await readdir(tmpDir(root))).toEqual([]);
});

test("receive cleans up when the source fails mid-stream", async () => {
  const store = new BlobStore(root);
  const boom = new Error("transport died");
  async function* failing(): AsyncGenerator<Uint8Array> {
    yield Buffer.alloc(8);
    throw boom;
  }

  await expect(store.receive(digest(Buffer.alloc(8)), 8, failing(), "alice")).rejects.toBe(boom);
  expect(await readdir(tmpDir(root))).toEqual([]);
});

test("receive never overwrites an already published blob", async () => {
  const store = new BlobStore(root);
  const bytes = Buffer.from("published bytes");
  const sha = digest(bytes);
  const path = await store.receive(sha, bytes.length, once(bytes), "alice");
  const before = await stat(path);

  const again = await store.receive(sha, bytes.length, once(Buffer.from("other bytes!")), "bob");
  const after = await stat(path);

  expect(again).toBe(path);
  expect(after.ino).toBe(before.ino);
  expect(after.mtimeMs).toBe(before.mtimeMs);
  expect(await Bun.file(path).text()).toBe("published bytes");

  expect(await code(store.receive(sha, 4, once(bytes), "bob"))).toBe("blob_too_large");
});

test("receive enforces the per-peer and total quotas", async () => {
  const first = Buffer.alloc(10, 1);
  const second = Buffer.alloc(10, 2);
  const perPeerRoot = join(root, "per-peer");
  const perPeer = new BlobStore(perPeerRoot, { quotaPerPeer: 10 });
  await perPeer.receive(digest(first), 10, once(first), "alice");
  expect(await code(perPeer.receive(digest(second), 10, once(second), "alice"))).toBe("blob_quota");
  await perPeer.receive(digest(second), 10, once(second), "bob");
  expect(await readdir(tmpDir(perPeerRoot))).toEqual([]);

  const totalRoot = join(root, "total");
  const total = new BlobStore(totalRoot, { quotaTotal: 10 });
  await total.receive(digest(first), 10, once(first), "alice");
  expect(await code(total.receive(digest(second), 10, once(second), "bob"))).toBe("blob_quota");
  expect(await readdir(tmpDir(totalRoot))).toEqual([]);
});

test("authorize passes only for the envelope's own digest and its two peers", async () => {
  const store = new BlobStore(root);
  const sha = digest(Buffer.from("x"));
  const env = envelope({ blob: { sha256: sha, size: 1, name: "x.txt" } });
  const lookup = async (id: string): Promise<Envelope | undefined> => (id === env.id ? env : undefined);

  await store.authorize(env.id, sha, "alice", lookup);
  await store.authorize(env.id, sha, "bob", lookup);

  expect(await code(store.authorize("missing", sha, "alice", lookup))).toBe("blob_unauthorized");
  expect(await code(store.authorize(env.id, digest(Buffer.from("y")), "alice", lookup))).toBe("blob_unauthorized");
  expect(await code(store.authorize(env.id, sha, "carol", lookup))).toBe("blob_unauthorized");

  const noBlob = envelope({ id: "e2" });
  const noBlobLookup = async (): Promise<Envelope | undefined> => noBlob;
  expect(await code(store.authorize(noBlob.id, sha, "alice", noBlobLookup))).toBe("blob_unauthorized");
});

async function seed(store: BlobStore, dir: string, names: readonly string[]): Promise<string[]> {
  const shas: string[] = [];
  for (const name of names) {
    const file = join(dir, `${name}.bin`);
    await writeFile(file, Buffer.alloc(10, name.charCodeAt(0)));
    shas.push((await store.putFile(file)).sha256);
  }
  return shas;
}

test("gc drops the least recently used unpinned blobs until the total fits", async () => {
  const store = new BlobStore(join(root, "lru"), { quotaTotal: 15 });
  const [oldest, middle, newest] = (await seed(store, root, ["a", "b", "c"])) as [string, string, string];

  expect(await store.gc(0)).toBe(2);
  expect(await store.has(oldest)).toBe(false);
  expect(await store.has(middle)).toBe(false);
  expect(await store.has(newest)).toBe(true);

  expect(await store.gc(0)).toBe(0);
  store.unpin(newest, "never-pinned");
  expect(await store.gc(0)).toBe(0);
});

test("gc keeps a blob pinned by an undelivered envelope", async () => {
  const store = new BlobStore(join(root, "pinned"), { quotaTotal: 5 });
  const [oldest, newest] = (await seed(store, root, ["a", "b"])) as [string, string];

  store.pin(oldest, "e1");
  store.pin(oldest, "e2");
  expect(await store.gc(0)).toBe(1);
  expect(await store.has(oldest)).toBe(true);
  expect(await store.has(newest)).toBe(false);

  store.unpin(oldest, "e1");
  expect(await store.gc(0)).toBe(0);
  store.unpin(oldest, "e2");
  expect(await store.gc(0)).toBe(1);
  expect(await store.has(oldest)).toBe(false);
});

test("a restarted store adopts the blobs already on disk", async () => {
  const first = new BlobStore(join(root, "restart"));
  const sha = (await seed(first, root, ["a"]))[0]!;
  expect(await first.has(sha)).toBe(true);

  const stray = join(root, "restart", "blobs");
  await writeFile(join(stray, "zz"), "not a prefix directory");
  await mkdir(join(stray, "ab"), { recursive: true });
  await writeFile(join(stray, "ab", "stray"), "not a digest");

  const restarted = new BlobStore(join(root, "restart"), { quotaTotal: 5 });
  expect(await restarted.has(sha)).toBe(true);
  expect(await restarted.gc(0)).toBe(1);
  expect(await restarted.has(sha)).toBe(false);
  expect(await Bun.file(join(stray, "ab", "stray")).exists()).toBe(true);
});

test("freeSpace reports the free bytes of the blob volume", async () => {
  const store = new BlobStore(root);
  expect(await store.freeSpace()).toBeGreaterThan(0);
  expect(await readdir(join(root, "blobs"))).toEqual([]);
});
