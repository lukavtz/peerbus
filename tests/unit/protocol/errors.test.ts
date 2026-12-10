import { expect, test } from "bun:test";
import { PEERBUS_CODES, PeerBusError, type PeerBusCode } from "../../../src/protocol/errors.ts";

test("the code union has exactly the seventeen protocol codes", () => {
  const all: readonly PeerBusCode[] = PEERBUS_CODES;
  expect(all).toEqual([
    "bad_frame",
    "bad_mac",
    "bad_envelope",
    "unknown_peer",
    "peer_identity_mismatch",
    "rate_limited",
    "spool_full",
    "blob_unauthorized",
    "blob_too_large",
    "blob_corrupt",
    "blob_quota",
    "no_session",
    "consent_denied",
    "consent_timeout",
    "unsupported",
    "timeout",
    "internal",
  ]);
  // @ts-expect-error a code outside the union must not typecheck
  new PeerBusError("nope");
});

test("code survives instanceof, detail is optional", () => {
  const bare = new PeerBusError("bad_mac");
  expect(bare).toBeInstanceOf(PeerBusError);
  expect(bare).toBeInstanceOf(Error);
  expect(bare.name).toBe("PeerBusError");
  expect(bare.code).toBe("bad_mac");
  expect(bare.message).toBe("bad_mac");
  expect(bare.detail).toBeUndefined();

  const detailed = new PeerBusError("spool_full", "undelivered limit reached");
  expect(detailed.code).toBe("spool_full");
  expect(detailed.detail).toBe("undelivered limit reached");
  expect(detailed.message).toBe("undelivered limit reached");
});
