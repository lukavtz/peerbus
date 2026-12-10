# 0012 — Wake budget and injection caps

**Context.** Peer mail can start turns, so a chatty or hostile peer could keep an agent's session permanently busy and flood its context.

**Decision.** Real wakes are capped at `WAKE_BUDGET_PER_HOUR` per peer in a sliding window — beyond it `say` degrades to `nextTurn` without a turn trigger — and at most `MAX_INJECT_PER_TURN` envelopes are injected per turn, the rest waiting for the next turn; injected text is truncated to `MAX_INJECT_BYTES`.

**Consequence.** A session's attention cannot be monopolized by a peer and context growth stays bounded; mail beyond the caps is delayed rather than dropped, so delivery latency rises under load.
