# 0009 — Consent routed through the extension

**Context.** `ask` runs the user's model on a peer's question, so it needs a human decision, but the daemon has no UI and must not grow one.

**Decision.** The daemon asks over local IPC (`ask.in {consentRequired}`) and waits for the extension's answer; the extension owns `ctx.ui.confirm` and shows the peer, node and token limit — never the question text.

**Consequence.** Consent is per envelope, bounded by `CONSENT_TIMEOUT_MS` and consumed atomically, and no peer-controlled text ever reaches a dialog; a machine with no connected session answers `no_session`.
