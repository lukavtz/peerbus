# 0003 — Dedup, not a nonce window

**Context.** At-least-once delivery retries the same frame byte for byte, so any freshness or nonce window rejects legitimate retries and clocks are untrusted anyway.

**Decision.** Replays are suppressed by a durable dedup set keyed on envelope id, written and fsynced before the ack is sent; there is no `ts` and no nonce in the frame.

**Consequence.** Retries are safe and idempotent, at the cost of disk I/O per envelope, a bounded memory set (`DEDUP_MAX`, `DEDUP_TTL_MS`), and a replay that arrives after the TTL expires being delivered again.
