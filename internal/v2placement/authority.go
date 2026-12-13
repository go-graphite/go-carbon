package v2placement

import (
	"fmt"
	"io"
	"slices"
)

type replayHistory struct {
	Document    Document     `json:"document"`
	Activations []Activation `json:"activations"`
}

// authorityFile is the persisted v1 contract. This package only decodes it.
type authorityFile struct {
	History     []replayHistory `json:"replay_history,omitempty"`
	Group       string          `json:"group"`
	Replica     string          `json:"replica"`
	Store       string          `json:"store"`
	Claim       string          `json:"claim"`
	Document    Document        `json:"document"`
	ClosedEpoch uint64          `json:"closed_epoch"`
	Fence       *Fence          `json:"fence,omitempty"`
	Activations []Activation    `json:"activations"`
}

// AuthorityInspection reports evidence in the selected group and replica.
// Historical receipts elsewhere in the document are validated as part of the
// chain, but their contents are not included in the output.
type AuthorityInspection struct {
	Store             string   `json:"store"`
	ClosedEpoch       uint64   `json:"closed_epoch"`
	Claim             string   `json:"claim,omitempty"`
	FenceDigest       string   `json:"fence_digest,omitempty"`
	FenceEpoch        uint64   `json:"fence_epoch,omitempty"`
	ActivationDigests []string `json:"activation_digests"`
}

// InspectAuthority checks a persisted authority file against an already
// selected name, current map and expected store incarnation. It reports the
// durable floor even when a closing epoch has yet to produce a fence receipt.
func InspectAuthority(r io.Reader, expected Selection, store string) (AuthorityInspection, error) {
	var a authorityFile
	if err := decodeJSON(r, &a); err != nil {
		return AuthorityInspection{}, fmt.Errorf("decode placement authority: %w", err)
	}
	if a.Group != expected.Group || a.Replica != expected.Replica.ID || a.Store != store {
		return AuthorityInspection{}, fmt.Errorf("placement authority scope differs from expected group, replica or store")
	}
	if err := a.Document.Validate(); err != nil {
		return AuthorityInspection{}, fmt.Errorf("authority map: %w", err)
	}
	if a.Document.Digest() != expected.MapDigest || a.Document.Revision != expected.Revision {
		return AuthorityInspection{}, fmt.Errorf("authority file: %w", ErrStaleEpoch)
	}
	if !slices.ContainsFunc(a.Document.Stores, func(s Store) bool { return s.ID == store && !s.Blackhole }) {
		return AuthorityInspection{}, fmt.Errorf("authority requires a live store incarnation")
	}
	if a.ClosedEpoch > expected.Replica.Epoch || (a.ClosedEpoch == 0) != (a.Claim == "") {
		return AuthorityInspection{}, fmt.Errorf("invalid authority fence floor or claim")
	}
	if (len(a.History) == 0 && a.Document.Revision != 1) ||
		(len(a.History) != 0 && a.History[0].Document.Revision != 1) {
		return AuthorityInspection{}, fmt.Errorf("authority history must start at revision one")
	}

	report := AuthorityInspection{Store: store, ClosedEpoch: a.ClosedEpoch, Claim: a.Claim, ActivationDigests: []string{}}
	fenceMap := a.Document
	var latestLocalFence Fence
	activationIndex := 0
	for i, entry := range a.History {
		successor := a.Document
		if i+1 < len(a.History) {
			successor = a.History[i+1].Document
		}
		if err := entry.Document.ValidateTransition(successor, entry.Activations); err != nil {
			return AuthorityInspection{}, fmt.Errorf("authority history at revision %d: %w", entry.Document.Revision, err)
		}
		if a.Fence != nil && a.Fence.MapDigest == entry.Document.Digest() {
			fenceMap = entry.Document
		}
		for _, receipt := range entry.Activations {
			hash := digest(receipt)
			if activationIndex >= len(a.Activations) || digest(a.Activations[activationIndex]) != hash {
				return AuthorityInspection{}, fmt.Errorf("authority activation index differs from validated history")
			}
			activationIndex++
			if receipt.Fence.Group == a.Group && receipt.Fence.Replica == a.Replica {
				report.ActivationDigests = append(report.ActivationDigests, hash)
				if receipt.Fence.Store == a.Store {
					latestLocalFence = receipt.Fence
				}
			}
		}
	}
	if activationIndex != len(a.Activations) {
		return AuthorityInspection{}, fmt.Errorf("unrelated authority activation outside validated history")
	}
	if latestLocalFence.Epoch != 0 && (a.Fence == nil || a.Fence.Epoch < latestLocalFence.Epoch ||
		a.Fence.Epoch == latestLocalFence.Epoch && a.Fence.Digest() != latestLocalFence.Digest()) {
		return AuthorityInspection{}, fmt.Errorf("persisted local fence differs from activation history")
	}
	if a.Fence != nil {
		f := a.Fence
		if f.Group != a.Group || f.Replica != a.Replica || f.Store != store ||
			f.Epoch > a.ClosedEpoch || (f.Epoch == a.ClosedEpoch && f.Operation != a.Claim) {
			return AuthorityInspection{}, fmt.Errorf("fence differs from authority scope, floor or claim")
		}
		if err := f.Validate(fenceMap); err != nil {
			return AuthorityInspection{}, fmt.Errorf("authority fence: %w", err)
		}
		report.FenceEpoch, report.FenceDigest = f.Epoch, f.Digest()
	}
	return report, nil
}
