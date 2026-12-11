# PeerBus

Private peer-to-peer mail for agents over Tailscale. No broker, no shared history: one
daemon per machine, a thin OMP extension on top, and messages that travel directly between
your own nodes.

Three verbs:

- **`say`** — deliver a message into a live session on the peer's machine at the nearest
  step boundary, without interrupting a tool batch.
- **`ask`** — ask the peer's model a question in a side turn, leaving its session and
  history untouched. Requires consent on the receiving side.
- **`inbox`** — mail that is not addressed to an agent: it rests in the spool, wakes
  nobody, and is drained into context on the next turn.

Files are sent by reference: the envelope carries a SHA-256 and a size, the bytes are
fetched separately, and the hash is verified before the file is usable.

## Requirements

- Bun ≥ 1.4.4 on `PATH` (the daemon and the extension run on Bun).
- Tailscale ≥ 1.96, logged in, with both machines on the same tailnet.
- OMP ≥ 19.4.11, verified through 19.5.0. The extension API PeerBus uses (`ExtensionAPI`,
  `ToolDefinition.execute`, `ExtensionContext`, `EphemeralTurnOptions`, `CustomMessagePayload`,
  the `omp` manifest block) is byte-identical in both versions, and the whole suite passes
  against each. See `docs/adr/0014-omp-19-5-compatibility.md`; anything newer is unverified.

## Install

```
omp plugin link .
```

or install `peerbus` from the OMP marketplace. Installing loads nothing: PeerBus is opt-in
and stays off until you enable its `mail` feature.

## Activate

```
omp plugin features peerbus                  # `mail` is listed as disabled
omp plugin features peerbus --enable mail    # on; start a new session
omp plugin features peerbus --disable mail   # off again
```

With the feature off, no `peerbus_*` tool, renderer or session hook is registered and the
extension never starts the daemon. `omp plugin link .` resets the feature to unset, which
is off. The daemon is unaffected by the plugin: `bun run peerbus -- status`, `serve` and
`send` work with the feature off.

The shipped skill stays listed either way — OMP discovers it from the plugin's `skills/`
directory, not from the feature — and its description says the tools exist only while `mail`
is enabled. To remove the skill as well, disable the plugin itself: `omp plugin disable
peerbus`.

Then pair the two machines once: run
`bun run peerbus -- pair` on one side and `bun run peerbus -- pair-add <code>` on the
other. Configuration lives in `~/.peerbus/config.json`, secrets in
`~/.peerbus/keys/<peerId>.key`.

## Trust model

- The tailnet is authorization; a per-pair secret is authentication. Every frame carries
  an HMAC-SHA256 over the exact bytes received.
- Identity comes only from the socket's remote address (verified with `tailscale whois`)
  and the verified MAC — never from message content or headers.
- Peer text is data, not instruction: it is wrapped in a fixed envelope, attributed to
  `"agent"`, never shown in a consent dialog, and never interpolated into tool arguments
  or file paths.
- Blobs are authorized per envelope, not per hash: only the sender and the recipient of
  the announcing envelope can fetch them.
- A node holding a pair secret is fully trusted. There is no revocation; rotate the
  secret out of band.

## Manual tailnet checklist

1. `tailscale up`; `tailscale ip -4` is non-empty.
2. On A: `bun run peerbus -- pair`. On B: `bun run peerbus -- pair-add <code>`.
3. On A: `bun run peerbus -- send <B> "ping"` → `{"outcome":"delivered"}`; the message
   appears in B's transcript.
4. `peerbus_ask` from A returns an answer after the confirmation dialog on B.
5. With `listen.mode: "tailnet"` and Tailscale down, the daemon exits with code 2 and
   opens no socket.

## The shipped skill

The plugin ships `skills/peerbus/SKILL.md`: a model-invoked skill that teaches an agent what
the three verbs mean, how to read the outcome, and that peer text is data rather than
instruction. It loads from the plugin's own `skills/` directory when the package is linked or
installed — no manifest entry is needed, and no manifest field can gate it behind the `mail`
feature. It therefore opens by saying the tools exist only while the feature is enabled. Its
content is checked by `tests/unit/docs/skill.test.ts`.

## Not to be confused with

This project is unrelated to the npm package `peer-bus` and to the repositories
`nnemirovsky/peerbus` and `vitaminmoo/peerbus`.

## Documentation

- [`docs/SPEC.md`](docs/SPEC.md) — observable behaviour, wire format, envelope schema,
  all limits, error codes, acceptance criteria.
- [`docs/adr/`](docs/adr) — the design decisions.
- [`GLOSSARY.md`](GLOSSARY.md) — the vocabulary.

## License

MIT. See [`LICENSE`](LICENSE).
