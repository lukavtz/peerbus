# Glossary

**Peer** — another machine on the same tailnet, identified by a short peer id and reached at its Tailscale address. Each peer holds one shared secret per pair.

**Envelope** — one unit of mail: an id, a kind, a sender, a recipient and kind-specific payload. An envelope is the unit of dedup, of spooling and of blob authorization.

**Frame** — the single line of bytes that carries one envelope across the wire, authenticated by a MAC. A frame is what is retried byte for byte.

**Spool** — the durable local store of received mail, from which a session drains what has not been delivered yet. It survives daemon and session restarts.

**Blob** — a file attached to an envelope by reference: the envelope carries its hash and size, the bytes are fetched separately and verified.

**Dedup** — the record of envelope ids already accepted, written to disk before an envelope is acknowledged. It is the only replay defence.

**Consent** — the human decision that lets a peer run this machine's model on a question. It is granted per envelope, expires, and cannot be reused.

**Wake budget** — the per-peer allowance of mail that may actually start a turn. Beyond it, mail is queued into context without waking the session.

**Loopback mode** — a development listening mode bound to `127.0.0.1` that makes no Tailscale calls. It exists so the whole system can be tested without a tailnet.
