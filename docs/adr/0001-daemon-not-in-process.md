# 0001 — Daemon not in process

**Context.** An OMP extension lives inside a session: it dies with the session, cannot survive an abort, and must not hold sockets or long-lived state.

**Decision.** Mail state, sockets and the spool live in one daemon per machine; the extension is a thin client over local IPC.

**Consequence.** Mail survives session restarts and multiple concurrent sessions, at the cost of a lifecycle to manage (lock, `daemon.json`, idle exit) and an extra local trust boundary.
