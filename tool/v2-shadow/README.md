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
