package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"syscall"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2recv"
	"github.com/go-graphite/go-carbon/points"
)

const maxReplayPoints = 1 << 20

type replayPoint struct {
	Name      string `json:"name"`
	Timestamp int64  `json:"timestamp"`
	Bits      string `json:"bits"`
}

type replayAnchor struct {
	Points uint64 `json:"points"`
	SHA256 string `json:"sha256"`
}

func replayReceipt(out io.Writer, checkpoint v2daemon.MirrorCheckpoint) error {
	return json.NewEncoder(out).Encode(replayAnchor{Points: checkpoint.Points, SHA256: checkpoint.String()})
}

func runReplay(ctx context.Context, root, path string, out io.Writer) (err error) {
	var file *os.File
	if path != "" {
		file, err = os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, file.Close()) }()
		info, err := file.Stat()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return errors.New("classic shadow replay must be a regular file")
		}
	}
	mirror, err := v2daemon.OpenMirror(ctx, root)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, mirror.Close()) }()
	if file != nil {
		if err := replay(ctx, mirror, file); err != nil {
			return err
		}
	}
	return replayReceipt(out, mirror.Checkpoint())
}

func replay(ctx context.Context, mirror *v2daemon.Mirror, input io.Reader) error {
	if err := mirror.BeginCatchUp(); err != nil {
		return err
	}
	scanner := bufio.NewScanner(input)
	scanner.Buffer(nil, 32<<10)
	var anchor replayAnchor
	if !scanner.Scan() {
		return errors.Join(errors.New("classic shadow replay is missing its checkpoint anchor"), scanner.Err())
	}
	if err := json.Unmarshal(scanner.Bytes(), &anchor); err != nil {
		return fmt.Errorf("decode classic shadow replay anchor: %w", err)
	}
	prefix := v2daemon.MirrorCheckpoint{Points: anchor.Points}
	digest, err := hex.DecodeString(anchor.SHA256)
	if err != nil || len(digest) != len(prefix.Digest) {
		return errors.New("invalid classic shadow replay digest")
	}
	copy(prefix.Digest[:], digest)
	committed := mirror.Checkpoint()
	if prefix.Points > committed.Points {
		return errors.New("classic shadow replay starts after the durable prefix")
	}
	matched := prefix == committed
	if prefix.Points == committed.Points && !matched {
		return errors.New("classic shadow replay anchor differs from the durable prefix")
	}

	batch := make([]v2recv.Point, 0, v2daemon.MirrorBatchPoints)
	for row := 0; scanner.Scan(); row++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if row == maxReplayPoints {
			return fmt.Errorf("classic shadow replay exceeds %d points", maxReplayPoints)
		}
		var record replayPoint
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			return fmt.Errorf("classic shadow row %d: %w", row+1, err)
		}
		bits, err := strconv.ParseUint(record.Bits, 16, 64)
		if err != nil || len(record.Bits) != 16 || len(record.Name) == 0 || len(record.Name) > points.MaxMetricNameBytes {
			return fmt.Errorf("classic shadow row %d has invalid value bits or name", row+1)
		}
		p := v2recv.Point{Name: record.Name, Point: points.Point{Timestamp: record.Timestamp, Value: math.Float64frombits(bits)}}
		if !matched {
			prefix.Add(p)
			if prefix.Points == committed.Points {
				if prefix != committed {
					return fmt.Errorf("classic shadow replay differs at durable prefix of %d points", committed.Points)
				}
				matched = true
			}
			continue
		}
		batch = append(batch, p)
		if len(batch) == cap(batch) {
			if err := mirror.Apply(batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if !matched {
		return errors.New("classic shadow replay ends before the durable prefix")
	}
	if len(batch) != 0 {
		if err := mirror.Apply(batch); err != nil {
			return err
		}
	}
	return mirror.FinishCatchUp()
}
