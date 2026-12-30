"""Add the in-memory seal sink only to the replay test binary.

Run from the checkout root and pass a private scratch directory. The regular
seal still uses the same tuple loop, dense writer and on-disk sink.
"""
import json
import sys
from pathlib import Path

scratch = Path(sys.argv[1]).resolve()
scratch.mkdir()
replace = {}


def overlay(path, *edits):
    source = Path(path).resolve()
    body = source.read_text()
    for before, after in edits:
        if body.count(before) != 1:
            raise SystemExit(f"{path}: replay overlay anchor changed: {before!r}")
        body = body.replace(before, after)
    destination = scratch / source.name
    destination.write_text(body)
    replace[str(source)] = str(destination)


overlay(
    "internal/v2part/sst.go",
    ("type hashedOutput struct {", "type hashedOutput struct {\n\treplay *[]byte"),
    (
        "n, err := o.buf.Write(b)",
        """if o.replay != nil {
		*o.replay = append(*o.replay, b...)
		_, _ = o.h.Write(b)
		o.n += uint64(len(b))
		return nil
	}
	n, err := o.buf.Write(b)""",
    ),
    (
        "func (o *hashedOutput) Finish() error {",
        "func (o *hashedOutput) Finish() error {\n\tif o.replay != nil { return nil }",
    ),
    (
        "func (o *hashedOutput) Abort() {",
        "func (o *hashedOutput) Abort() {\n\tif o.replay != nil { o.aborted = true; return }",
    ),
    (
        "func NewWriter(path string, spec Spec) (*Writer, error) {",
        """func NewWriter(path string, spec Spec) (*Writer, error) {
	return newReplayWriter(path, spec, nil)
}

func newReplayWriter(path string, spec Spec, replay *[]byte) (*Writer, error) {""",
    ),
    (
        "spec.Policies = policies\n\tf, err :=",
        """spec.Policies = policies
	if replay != nil {
		out := &hashedOutput{h: sha256.New(), replay: replay}
		table, err := newDenseSSTWriter(out)
		if err != nil {
			return nil, err
		}
		return &Writer{spec: spec, out: out, sst: table}, nil
	}
	f, err :=""",
    ),
)
overlay(
    "internal/v2part/dense_sst.go",
    ("if compress {", "if compress && w.out.replay == nil {"),
)
overlay(
    "internal/v2part/dense.go",
    (
        "spec.Encoding = DenseEncoding\n\tw, e := NewWriter(path, spec)",
        """return NewReplayDenseWriter(path, spec, nil)
}

func NewReplayDenseWriter(path string, spec Spec, replay *[]byte) (*DenseWriter, error) {
	spec.Encoding = DenseEncoding
	w, e := newReplayWriter(path, spec, replay)""",
    ),
)
overlay(
    "internal/v2core/rollup_planned_part.go",
    (
        "w, err := v2part.NewDenseWriter(path, part.Spec)",
        """return writeReplayRollupTuples(path, part, nil)
}

func writeReplayRollupTuples(path string, part plannedRollupPart, replay *[]byte) (v2part.Descriptor, error) {
	w, err := v2part.NewReplayDenseWriter(path, part.Spec, replay)""",
    ),
)
overlay(
    "internal/v2core/young_part_encoded_test.go",
    (
        "var writeYoungEncoded func(string, plannedRollupPart, *[]byte) (v2part.Descriptor, error)",
        "var writeYoungEncoded = writeReplayRollupTuples",
    ),
)

(scratch / "overlay.json").write_text(json.dumps({"Replace": replace}))
