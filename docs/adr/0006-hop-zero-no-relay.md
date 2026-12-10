# 0006 — Hop zero, no relay

**Context.** A relay capability would let one machine route mail between two others, turning every node into an unauditable intermediary.

**Decision.** Every envelope carries `hop`, v1 requires `hop === 0`, and anything else is rejected with `unsupported`; PeerBus never forwards.

**Consequence.** Every envelope is attributable to exactly one sender and one recipient; multi-hop delivery is out of scope for v1 and would need a new decision plus a trust model for intermediaries.
