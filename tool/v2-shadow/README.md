# Run a private native owner

Create a private packed root from a completed native checkpoint with
`storectl native bootstrap -key-policy packed`. Start the owner in the
foreground.

```sh
v2-shadow -root ./shadow-archive
```

Wait for `native owner ready` to confirm that the process holds the root. The command holds the same
nonblocking root lock as the offline native tools and the block importer.
It hydrates the committed catalog and the pending archive runs referenced by
that catalog. Incomplete or unreferenced L0 publications are discarded under
that lock. Keep an existing active store's root separate.

Send SIGINT or SIGTERM to close and release ownership. The same command
resumes from the last committed catalog after a process crash. Stop the owner
before opening the same root with `storectl native serve-readonly` or another
offline tool. `v2-shadow` opens no listener.

To apply one bounded batch of already resolved archive rows, pass
`-apply FILE`. Use the same JSON Lines format as `storectl native replay`.
The batch uses the root's existing packed names, policies and part scopes.
The command signals readiness after the batch is durable. Restarting with the
same batch safely retries it.

## Verify a classic Whisper migration

Start with a packed checkpoint made from the same classic store. Point the
classic daemon at its regular Whisper directory and its private shadow at the
packed checkpoint.

```toml
[v2]
mirror-writes = "shadow"
mirror-path = "/path/to/native-shadow"
```

Classic Whisper serves all reads in shadow mode. The native checkpoint must
already contain the names, policies and time partitions that receive live
writes. Monitor `v2_shadow_committed_points_total` and
`v2_shadow_dropped_points_total`. If the native writer fails or falls behind
its bounded queue, the shadow stops at its last durable prefix. Classic keeps
accepting writes. The default (`""`, also expressed as `"off"`) leaves the
native root closed.

With the classic daemon quiesced and the native root unowned, compare both
stores at the same retention clock. The report includes missing names, policy
differences and discrepancies in the presence or exact value bits of slots.
A mismatch exits nonzero.

```sh
v2-shadow -root ./shadow-archive -whisper ./whisper -now 1700000000
```

Save the receipt from `v2-shadow -root ./shadow-archive -checkpoint` before
starting a live session. It contains the durable point count and SHA-256 of
the ordered stream. After a stop or crash, use the same command to recover the
native journal and inspect its durable prefix. An initial owner-open failure
can leave the native root without a record of the attempted session. Treat
every unverified startup or classic-only interval as a gap to reconcile.
To resume, supply a complete
ordered capture of accepted classic points from the saved checkpoint to the
quiesced daemon, or bootstrap a new shadow from a fresh classic checkpoint.
The replay command verifies the portion already present in native storage
before appending any new points. Verify Whisper parity before restoring live
mirroring. Other classic writers must remain quiesced through this handoff.

```sh
v2-shadow -root ./shadow-archive -catch-up ./accepted.jsonl
```

The first JSON line of the replay is the saved checkpoint receipt. Each
following line contains `name`, `timestamp` in Unix seconds and `bits` as
16 hexadecimal digits representing the IEEE-754 value. A replay accepts up to
1,048,576 points. The caller provides the full ordered source capture. The
receipt verifies the shared prefix, and the Whisper comparison checks the
retention windows after catch-up.
