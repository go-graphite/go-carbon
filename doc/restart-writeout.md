# Writeout cadence across restarts

Automatic writeout pacing (`[whisper] max-updates-per-second = -1`) uses
wall-clock phases derived from each metric's hash. Starting a process or
finishing metadata warmup does not move these phases. A full batch remains
eligible during startup. Queue planning overlaps consumption of an existing
plan, including when every queued metric is already warm.

A checkpoint records each cached metric's first arrival in an optional companion
named `.arrival-v1.<dump filename>`. Its `GCAGE001` header identifies version 1.
Each record contains a varint name length, the name, a signed varint Unix
nanosecond arrival, and CRC32C over those fields. The complete companion is
validated before its ages are used. Ordinary dump point encodings are unchanged;
older readers ignore the companion. Checkpoint retirement removes it too.

By default, the continuous input log writes version 1 segments. Their stream
frames append a zstd skippable frame marked `AGE1`, with one signed varint Unix
nanosecond arrival per metric group. Readers that predate `AGE1` can skip that
metadata. The current reader also accepts version 1 frames without it.

With `[input-log] compact-arrival = true`, the continuous log writes version 2
segments after restart. Each stream frame appends sparse arrival deltas and their
length after the zstd point data. The encoding predicts from the previous arrival
for that metric in the segment. For a metric's first appearance, it predicts from
the preceding group in the frame, or zero at the start of the frame. The frame
CRC covers the arrival metadata in both formats. Both formats preserve point
timestamps and floating-point bits. The current binary reads both segment
versions under either setting. Startup capture continues to write version 1.

To roll back to a binary that only reads version 1:

1. Set `compact-arrival = false` and restart the current binary with the input
   log enabled and the same path.
2. Keep it running until replayed points persist, the truncate lag elapses,
   and `input_log_write_version` is `1` and `input_log_v2_segments` is `0`.
   The corresponding Graphite metrics are `inputLog.writeVersion` and
   `inputLog.v2Segments`. With version 1 selected, zero version 2 segments
   means the downgrade guard has also been removed.
3. Remove `compact-arrival` from the configuration, then restart with the
   previous binary and the same input-log path.

When upgrading from a dump or journal without ages, automatic pacing makes
restored entries eligible immediately under the existing writer admission limit.
It cannot reconstruct first arrival from a point timestamp, since backfill and
out-of-order input are supported. Subsequent dumps and journal replay preserve
the recorded age. Fixed-rate pacing keeps its existing startup behavior.
