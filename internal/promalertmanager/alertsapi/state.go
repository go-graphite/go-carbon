package alertsapi

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/prometheus/alertmanager/cluster/clusterpb"
	"github.com/prometheus/alertmanager/nflog/nflogpb"
	"github.com/prometheus/alertmanager/silence/silencepb"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// FrameCounts describes the entries as stored, including any duplicates across
// checkpoint parts. Expired counts records past their checkpoint retention
// deadline, which is distinct from a silence's end time.
type FrameCounts struct {
	Retained int `json:"retained"`
	Expired  int `json:"expired"`
}

type StateSummary struct {
	Tenant        string      `json:"tenant"`
	Parts         int         `json:"parts"`
	Silences      FrameCounts `json:"silences"`
	Notifications FrameCounts `json:"notifications"`
	UnknownParts  int         `json:"unknown_parts"`
}

// InspectState decodes the known, tenant-scoped parts of a checkpoint without
// starting Alertmanager or publishing any updates.
func InspectState(state *clusterpb.FullState, tenant string, now time.Time) (StateSummary, error) {
	out := StateSummary{Tenant: tenant, Parts: len(state.GetParts())}
	for _, part := range state.GetParts() {
		var err error
		switch part.GetKey() {
		case "sil:" + tenant:
			err = countFrames(part.GetData(), now, &out.Silences, &silencepb.MeshSilence{})
		case "nfl:" + tenant:
			err = countFrames(part.GetData(), now, &out.Notifications, &nflogpb.MeshEntry{})
		default:
			out.UnknownParts++
		}
		if err != nil {
			return StateSummary{}, fmt.Errorf("decode Alertmanager part %q: %w", part.GetKey(), err)
		}
	}
	return out, nil
}

type stateFrame interface {
	proto.Message
	GetExpiresAt() *timestamppb.Timestamp
}

func countFrames(data []byte, now time.Time, counts *FrameCounts, frame stateFrame) error {
	reader := bytes.NewReader(data)
	decode := protodelim.UnmarshalOptions{MaxSize: int64(len(data))}
	for reader.Len() > 0 {
		if err := decode.UnmarshalFrom(reader, frame); err != nil {
			if errors.Is(err, io.EOF) {
				return io.ErrUnexpectedEOF
			}
			return err
		}
		switch entry := frame.(type) {
		case *silencepb.MeshSilence:
			if entry.GetSilence().GetId() == "" {
				return errors.New("missing silence ID")
			}
		case *nflogpb.MeshEntry:
			if entry.GetEntry().GetReceiver() == nil {
				return errors.New("missing notification receiver")
			}
		}
		expires := frame.GetExpiresAt()
		if err := expires.CheckValid(); err != nil {
			return fmt.Errorf("invalid expiry: %w", err)
		}
		if expires.AsTime().After(now) {
			counts.Retained++
		} else {
			counts.Expired++
		}
	}
	return nil
}
