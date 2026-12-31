package alertsapi

import (
	"bytes"
	"testing"
	"time"

	"github.com/prometheus/alertmanager/cluster/clusterpb"
	"github.com/prometheus/alertmanager/nflog/nflogpb"
	"github.com/prometheus/alertmanager/silence/silencepb"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

func TestInspectState(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var silences, notifications bytes.Buffer
	for _, expires := range []time.Time{now.Add(time.Hour), now.Add(-time.Hour)} {
		expiry := timestamppb.New(expires)
		if _, err := protodelim.MarshalTo(&silences, &silencepb.MeshSilence{
			Silence:   &silencepb.Silence{Id: "silence", EndsAt: timestamppb.New(now.Add(-time.Minute))},
			ExpiresAt: expiry,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := protodelim.MarshalTo(&notifications, &nflogpb.MeshEntry{
			Entry:     &nflogpb.Entry{Receiver: &nflogpb.Receiver{GroupName: "receiver"}},
			ExpiresAt: expiry,
		}); err != nil {
			t.Fatal(err)
		}
	}
	state := &clusterpb.FullState{Parts: []*clusterpb.Part{
		{Key: "sil:example", Data: silences.Bytes()},
		{Key: "nfl:example", Data: notifications.Bytes()},
		{Key: "future", Data: []byte{0xff}},
		{Key: "sil:other", Data: []byte{0xff}},
	}}
	data, err := proto.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	envelope := protowire.AppendVarint(protowire.AppendTag(nil, 31, protowire.VarintType), 1)
	envelope = protowire.AppendBytes(protowire.AppendTag(envelope, 1, protowire.BytesType), data)
	decoded, err := alertstore.DecodeFullState(envelope)
	if err != nil {
		t.Fatal(err)
	}
	got, err := InspectState(decoded, "example", now)
	want := StateSummary{
		Tenant: "example", Parts: 4, UnknownParts: 2,
		Silences: FrameCounts{Retained: 1, Expired: 1}, Notifications: FrameCounts{Retained: 1, Expired: 1},
	}
	if err != nil || got != want {
		t.Fatalf("summary = %+v, %v; want %+v", got, err, want)
	}
	if !proto.Equal(decoded, state) {
		t.Fatal("inspection modified the decoded checkpoint")
	}
	decoded.Parts[0].Data = []byte{0x09, 0x00}
	if _, err := InspectState(decoded, "example", now); err == nil {
		t.Fatal("accepted a truncated silence frame")
	}
}
