# 0007 — Zero runtime dependencies

**Context.** PeerBus handles secrets, sockets and files on developer machines; every runtime dependency is supply-chain surface the user must audit.

**Decision.** Runtime code uses only `node:*` and Bun built-ins; `package.json` declares no `dependencies`, and CI enforces it.

**Consequence.** The plugin installs without a dependency tree and has a small audit surface, at the cost of writing hashing, framing, IPC and stream handling by hand.
