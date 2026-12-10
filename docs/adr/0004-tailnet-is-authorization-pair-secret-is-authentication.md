# 0004 — Tailnet is authorization, pair secret is authentication

**Context.** Two independent questions must be answered per connection: may this machine talk to me at all, and is this really the peer it claims to be.

**Decision.** The tailnet (plus `tailscale whois` on the remote address) decides reachability and binds the connection to a node name; a per-pair secret derived through HKDF authenticates every frame's MAC.

**Consequence.** Identity is taken only from `socket.remoteAddress` and a verified MAC — never from frame content, headers or proxy strings; a node that holds the pair secret is fully trusted, and there is no revocation beyond out-of-band secret rotation.
