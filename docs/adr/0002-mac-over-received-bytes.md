# 0002 — MAC over received bytes

**Context.** Signing a re-serialized envelope requires canonicalization, and canonicalization bugs (key order, duplicate keys, `__proto__`) become authentication bugs.

**Decision.** The frame MAC is computed over the exact received bytes of `<from> <to> <body>`; no canonical form exists and the body is parsed only after the MAC verifies.

**Consequence.** Authentication covers exactly what arrived, and the parser never runs on unauthenticated input; the cost is that the wire format is positional and cannot be reordered or extended without a version bump.
