# 0005 — Blob authorization per envelope

**Context.** A content-addressed store invites a "download by hash" primitive, which turns any leaked or guessed hash into an exfiltration channel.

**Decision.** A blob fetch carries `{id, sha256}` and is authorized against the spool: the envelope with that id must exist, its `blob.sha256` must match, and the requester must be its sender or recipient. No download-by-hash and no blob listing exist.

**Consequence.** Blobs are reachable only by the two parties to the envelope that announced them; the cost is a spool lookup per fetch and that an envelope deleted from the spool makes its blob unfetchable.
