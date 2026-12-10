# 0013 — OMP API verified against upstream

**Context.** The installed OMP binary is 19.4.11, but the author's fork `lukavtz/oh-my-pi` sits at 19.4.1 and is stale, while upstream `can1357/oh-my-pi` tag `v19.4.11` matches the binary; an earlier assumption held that the source cross-check was incomplete.

**Decision.** PeerBus develops and typechecks against `@oh-my-pi/pi-coding-agent@19.4.11` from npm and treats upstream source at tag `v19.4.11` as the authority for extension API signatures, with `omp://` documentation as secondary.

**Consequence.** The "source cross-check incomplete" assumption is closed and delivery and ephemeral-turn semantics are specified from real signatures (`sendMessage` options, `runEphemeralTurn` refusals); signatures must be re-verified against the matching upstream tag before moving to a newer binary.
