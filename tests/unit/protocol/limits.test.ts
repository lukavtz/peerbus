import { expect, test } from "bun:test";
import * as limits from "../../../src/protocol/limits.ts";

test("every limit is pinned", () => {
  expect({ ...limits }).toEqual({
    MAX_FRAME_BYTES: 65_536,
    MAX_ENVELOPE_BYTES: 48_000,
    MAX_TEXT_BYTES: 32_768,
    MAX_INJECT_BYTES: 8_192,
    MAX_INJECT_PER_TURN: 3,
    WAKE_BUDGET_PER_HOUR: 20,
    ASK_BUDGET_PER_HOUR: 30,
    MAX_BLOB_BYTES: 67_108_864,
    MAX_BLOB_NAME_BYTES: 255,
    BLOB_CHUNK_BYTES: 1_048_576,
    BLOB_QUOTA_PER_PEER: 1_073_741_824,
    BLOB_QUOTA_TOTAL: 4_294_967_296,
    MAX_BLOB_FETCHES_PER_MIN: 10,
    MAX_CONCURRENT_BLOBS: 2,
    MAX_PEERS: 32,
    MAX_CONNS: 32,
    MAX_CONNS_PER_PEER: 4,
    MAX_ACCEPTS_PER_MIN: 20,
    HANDSHAKE_TIMEOUT_MS: 10_000,
    IDLE_TIMEOUT_MS: 30_000,
    CONNECT_TIMEOUT_MS: 5_000,
    MAX_FRAMES_PER_MIN: 600,
    MAX_JSON_DEPTH: 32,
    SEND_BACKOFF_MS: [1000, 2000, 4000, 8000, 16000, 30000, 30000, 30000],
    SAY_TOOL_WAIT_MS: 10_000,
    ASK_TIMEOUT_MS: 120_000,
    ASK_TIMEOUT_MIN_MS: 1000,
    ASK_TIMEOUT_MAX_MS: 300_000,
    ASK_MAX_TOKENS: 4_096,
    ASK_MAX_TOKENS_MAX: 16_384,
    ASK_MAX_CONTEXT_BYTES: 1_048_576,
    CONSENT_TIMEOUT_MS: 60_000,
    CONSENT_TTL_MS: 60_000,
    MAX_UNDELIVERED: 10_000,
    SPOOL_MAX_BYTES: 1_073_741_824,
    SPOOL_COMPACT_BYTES: 8_388_608,
    DEDUP_MAX: 10_000,
    DEDUP_TTL_MS: 86_400_000,
    IPC_MAX_FRAME_BYTES: 1_048_576,
    DAEMON_IDLE_EXIT_MS: 900_000,
    DEFAULT_PORT: 9737,
  });
});

test("send backoff is eight non-decreasing delays", () => {
  const backoff = limits.SEND_BACKOFF_MS;
  expect(backoff).toHaveLength(8);
  for (let i = 1; i < backoff.length; i++) expect(backoff[i]!).toBeGreaterThanOrEqual(backoff[i - 1]!);
});
