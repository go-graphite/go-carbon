# Live classic-to-v2 cutover rehearsal

Run on a Linux test host with Bash, Python 3.9+, Go 1.27.0, GNU coreutils and
`ss`. Use a private scratch directory on a filesystem with at least 1 GiB
free. Place the classic `v1-bkmaster-b18adeeb` executable in that directory.
From the repository root, run `bash test/live-cutover/run.sh "$scratch"`
at low priority on a free eight-CPU set. The launcher builds v2 and the
native converter. All daemons run as children of the opted-in Go test on
ephemeral loopback ports. Without the opt-in the test skips.

The fixture targets ten minutes of classic traffic at eight points per
second and stops at the first failed gate. Each batch is synced into an
independent ordered queue before routing. The rehearsal compares both archive grids, installs a
fenced baseline for overlapping multiarchive names, and includes a late
coarse-archive write and one exact duplicate. Per-name read verification
uses the queue's original timestamps and binary64 values. The test prints
JSON stage receipts to the test log.
Keep the log and the checkpoint receipts, then remove the private scratch
directory.
