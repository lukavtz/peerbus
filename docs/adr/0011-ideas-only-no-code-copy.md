# 0011 — Ideas only, no code copy

**Context.** Prior art exists for agent mail over Tailscale, but its licences range from unclear to rider-restricted, and this repository is public.

**Decision.** No code is copied from anywhere; only ideas are taken, and all code is written from scratch. Specifically:

- No code from `raw/Ascii-Motion/src/mcp/**` — licence unclear, and this repository is public.
- Nothing from `mcp_agent_mail*` — MIT with an OpenAI/Anthropic rider.
- Nothing from `agentnet` — no licence.
- Ideas only, own code, from `yobiru` (whois-bound identity, idempotent accept, rejection of unknown fields), `agent-tincan`, `danieljohnmorris/peer-bus` (hello-then-close handshake, TOCTOU-checked attachments), `nnemirovsky/peerbus` (signing received bytes, dedup by id), `omp-peers` (wake budget), `freezed-corpse-143/peer-bus` (MIT), and the author's own `aurifex`, `voxellume`, `assay` and `steerloop` (MIT).

**Consequence.** The implementation is original and licence-clean, and the provenance of every borrowed idea is on record; ideas carry no code, so each one was re-derived and re-tested here.
