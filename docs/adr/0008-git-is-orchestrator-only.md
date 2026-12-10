# 0008 — Git is orchestrator-only

**Context.** Parallel workers writing into one repository race on the index and can commit each other's half-finished work.

**Decision.** Workers never run `git add`, `git commit` or `git push`; they work in separate checkouts and report, and the orchestrator alone applies, reviews and commits explicit paths.

**Consequence.** History is linear, one commit per slice, with no interleaved or accidental commits; the cost is an apply/review step after every worker report.
