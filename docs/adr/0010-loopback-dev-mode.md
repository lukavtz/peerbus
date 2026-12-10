# 0010 — Loopback dev mode

**Context.** CI and local development run without a logged-in Tailscale, so a tailnet-only listener makes the whole system untestable automatically.

**Decision.** `listen.mode: "loopback"` binds `127.0.0.1` and makes no Tailscale calls; `tailnet` mode stays the default and refuses to start without a Tailscale IPv4.

**Consequence.** Every protocol, spool, blob and consent path is covered by automated tests on two local daemons, while the tailnet-specific checks (whois binding, address assertion, exit codes) remain a manual checklist.
