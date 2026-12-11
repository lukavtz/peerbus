# 0015 — Opt-in activation through a plugin feature

**Context.** An extension listed in the base `omp.extensions` array always loads, so a linked
PeerBus would register `peerbus_say` / `peerbus_ask` / `peerbus_inbox` / `peerbus_status`, start
the daemon and inject mail in every session of every project on the machine. Peer mail is not
something an operator should get by installing a package. OMP's plugin manifest has a feature
mechanism for exactly this: entries under `omp.features.<name>` load only when the feature is
enabled, and with `default: false` an unset plugin stays off. `PluginFeature` carries
`extensions`, `tools`, `hooks` and `commands` — no `skills`. Skill discovery is separate: the
`omp-plugins` provider scans the linked package's `skills/` directory regardless of
`enabledFeatures`, so the shipped skill stays listed while the tools are gone.

**Decision.** The extension lives only under `omp.features.mail.extensions` with
`default: false`; the base `omp.extensions` array is removed, so nothing loads until an
operator runs `omp plugin features peerbus --enable mail`. The skill is not gated — no manifest
field can gate it — but its description and first section state that the tools exist only while
the feature is enabled, name `peerbus_status` as the check, and give the exact enable command, so
an agent reading the session never calls a tool that is not registered. `omp plugin disable
peerbus` remains the only switch that removes both the skill and the extension, and is documented
as such.

**Consequence.** Installing or linking PeerBus changes nothing in a session: no tools, no
renderer, no session hooks, no daemon spawn. Enabling is one explicit command and needs a new
session; `omp plugin link .` resets the feature state to unset, which is off again. The daemon
(`bun run peerbus -- …`) is independent of the plugin and keeps running either way. The residual
cost is one always-listed skill line that names the enable command.
