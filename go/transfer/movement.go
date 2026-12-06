// Package transfer contains portable movement/copy verification machinery. It
// has no SQLite/postgres/cloud dependency; composition roots inject storage and
// registry implementations.
package transfer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// CopyEvidence is privacy-minimized immutable artifact evidence used by the
// movement protocol. The digest is evidence only; SQLite manifest digest may
// additionally be cataloged by the control plane.
type CopyEvidence struct {
	Path      string
	ByteCount int64
	Sha256    string
}

func CopyFileAtomic(ctx context.Context, sourcePath, stagingPath string) (*CopyEvidence, error) {
	if err := core.ContextError("transfer.copy.atomic", ctx.Err()); err != nil {
		return nil, err
	}
	if sourcePath == "" || stagingPath == "" || sourcePath == stagingPath {
		return nil, fmt.Errorf("copy source/staging paths are invalid")
	}
	in, err := os.Open(sourcePath)
	if err != nil {
		return nil, err
	}
	defer in.Close()
	out, err := os.OpenFile(stagingPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(out, h), in)
	syncErr := out.Sync()
	closeErr := out.Close()
	if err := errors.Join(copyErr, syncErr, closeErr); err != nil {
		_ = os.Remove(stagingPath)
		return nil, err
	}
	return &CopyEvidence{Path: stagingPath, ByteCount: written, Sha256: hex.EncodeToString(h.Sum(nil))}, nil
}

// VerifyCopyEvidence independently re-hands the copied bytes. Digest equality is
// necessary evidence, never an ownership commit by itself.
func VerifyCopyEvidence(ctx context.Context, evidence CopyEvidence) error {
	if err := core.ContextError("transfer.copy.verify", ctx.Err()); err != nil {
		return err
	}
	in, err := os.Open(evidence.Path)
	if err != nil {
		return err
	}
	defer in.Close()
	h := sha256.New()
	n, err := io.Copy(h, in)
	if err != nil {
		return err
	}
	if n != evidence.ByteCount || hex.EncodeToString(h.Sum(nil)) != evidence.Sha256 {
		return core.NewError(core.ErrorCodeDatabaseCorrupt, "transfer.copy.verify", "movement artifact byte digest verification failed", false)
	}
	return nil
}

var copyForward = map[core.MovementState]core.MovementState{
	core.MovementPlanned:      core.MovementInitiated,
	core.MovementInitiated:    core.MovementPrefetching,
	core.MovementPrefetching:  core.MovementQuiescing,
	core.MovementQuiescing:    core.MovementFinalCopying,
	core.MovementFinalCopying: core.MovementVerifying,
	core.MovementVerifying:    core.MovementSwitching,
	core.MovementSwitching:    core.MovementCompleted,
}

var handoffForward = map[core.MovementState]core.MovementState{
	core.MovementPlanned:        core.MovementInitiated,
	core.MovementInitiated:      core.MovementQuiescing,
	core.MovementQuiescing:      core.MovementHandoffClosing,
	core.MovementHandoffClosing: core.MovementVerifying,
	core.MovementVerifying:      core.MovementSwitching,
	core.MovementSwitching:      core.MovementCompleted,
}

func NextForwardState(kind core.MovementKind, state core.MovementState) (core.MovementState, bool) {
	if kind == core.MovementKindSameStorageHandoff {
		next, ok := handoffForward[state]
		return next, ok
	}
	next, ok := copyForward[state]
	return next, ok
}

func ValidateForwardTransition(kind core.MovementKind, from, to core.MovementState) error {
	next, ok := NextForwardState(kind, from)
	if !ok || next != to {
		return core.NewError(core.ErrorCodeMovementBlocked, "transfer.transition", fmt.Sprintf("movement transition %s->%s is not valid for %s", from, to, kind), false)
	}
	return nil
}

// PrefetchActivationEvidence enforces the central authority rule: prefetch is
// non-authoritative even when bytes are byte-for-byte valid.
func ValidateActivationArtifactPurpose(purpose core.ArtifactPurpose) error {
	if purpose == core.ArtifactPurposeMovementPrefetch {
		return core.NewError(core.ErrorCodeMovementBlocked, "transfer.activation", "prefetch artifacts are non-authoritative and cannot activate a target", false)
	}
	if purpose != core.ArtifactPurposeMovementFinal {
		return core.NewError(core.ErrorCodeMovementBlocked, "transfer.activation", "target activation requires the complete post-freeze final artifact", false)
	}
	return nil
}

// HandoffEvidenceSatisfied requires exact verified resource-release evidence.
// Uncertainty is never converted to success: callers must use copy/restore.
func HandoffEvidenceSatisfied(closeReport *core.CloseReport) bool {
	return closeReport != nil && closeReport.ResourceReleaseVerified && closeReport.CloseOutcome == "verified-closed"
}

func NewID(prefix string) (string, error) {
	id, err := core.NewUUIDv7()
	if err != nil {
		return "", err
	}
	return prefix + string(id), nil
}
