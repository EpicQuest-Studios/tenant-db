// Package litestream provides the explicit uncertified-Litestream guardrail
// adapter required by the replication boundary. Litestream is an external
// writer/coordination actor. Until a deployment passes the replication
// conformance matrix, this adapter deliberately fails closed for every
// correctness-dependent operation; Litestream may then be used only as
// out-of-band asynchronous disaster recovery, never as movement authority.
package litestream

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

type Config struct {
	// DatabaseRoot and HostId identify the sole active owner's machine-local
	// storage attachment. They are guardrail inputs, not credentials.
	DatabaseRoot string
	HostId       string
}

// Adapter implements core.ReplicationAdapter by refusing uncertified
// coordination. This is intentional: returning an error is safer than
// fabricating enrollment, replication positions, pause/detach proof, purge
// proof, or checkpoint proof that Litestream did not verifiably provide.
type Adapter struct {
	cfg Config
}

func New(cfg Config) (*Adapter, error) {
	if strings.TrimSpace(cfg.DatabaseRoot) == "" || strings.TrimSpace(cfg.HostId) == "" {
		return nil, fmt.Errorf("litestream database root and host identity are required")
	}
	root, err := filepath.Abs(cfg.DatabaseRoot)
	if err != nil {
		return nil, err
	}
	cfg.DatabaseRoot = root
	return &Adapter{cfg: cfg}, nil
}

func (a *Adapter) evidence() core.JSONObject {
	return core.JSONObject{"technology": "litestream", "certificationStatus": "uncertified-out-of-band-dr-only", "ownedObjects": []string{"_litestream_seq", "_litestream_lock"}, "hostId": a.cfg.HostId}
}

func unavailable(op string) error {
	return core.NewError(core.ErrorCodeReplicationUnavailable, op, "litestream is uncertified out-of-band DR only and cannot be a movement correctness dependency", false)
}

// ValidateOutOfBandDRStorage enforces the one non-negotiable deployment
// guardrail that can be checked locally: the replicated database path must be
// on the configured same-host storage attachment. It does not enroll or imply
// replication correctness.
func (a *Adapter) ValidateOutOfBandDRStorage(path core.SafePath) error {
	clean, err := filepath.Abs(path.RootedPath)
	if err != nil {
		return err
	}
	root := a.cfg.DatabaseRoot
	if clean != root && !strings.HasPrefix(clean, root+string(filepath.Separator)) {
		return fmt.Errorf("litestream database path escapes configured same-host storage attachment")
	}
	return nil
}

func (a *Adapter) EnrollReplica(ctx context.Context, id core.DatabaseId, localPath core.SafePath, replicaConfig core.ReplicaConfig) (*core.ReplicaEnrollment, error) {
	return nil, unavailable("litestream.enroll")
}
func (a *Adapter) GetReplicaPosition(ctx context.Context, id core.DatabaseId) (*core.ReplicaPosition, error) {
	return nil, unavailable("litestream.position")
}
func (a *Adapter) WaitForReplicaBarrier(ctx context.Context, id core.DatabaseId, fence core.WriteFence) (*core.ReplicaBarrierReport, error) {
	return nil, unavailable("litestream.barrier")
}
func (a *Adapter) PauseReplica(ctx context.Context, id core.DatabaseId, reason string) (*core.ReplicaPauseReport, error) {
	return nil, unavailable("litestream.pause")
}
func (a *Adapter) ResumeReplica(ctx context.Context, id core.DatabaseId) error {
	return unavailable("litestream.resume")
}
func (a *Adapter) DetachReplica(ctx context.Context, id core.DatabaseId, finalBarrier *core.WriteFence) (*core.ReplicaDetachReport, error) {
	return nil, unavailable("litestream.detach")
}
func (a *Adapter) PurgeReplica(ctx context.Context, locator string, scope core.PurgeScope) (*core.ReplicaPurgeReceipt, error) {
	return nil, unavailable("litestream.purge")
}

// OwnedObjects is truthful even while uncertified: Litestream creates and owns
// these SQLite objects, so schema reconciliation must treat them as
// replication-owned rather than tenant schema or tenant data.
func (a *Adapter) OwnedObjects(ctx context.Context, version string) (*core.OwnedObjectInventory, error) {
	return &core.OwnedObjectInventory{Objects: []core.JSONObject{{"name": "_litestream_seq", "owner": "litestream"}, {"name": "_litestream_lock", "owner": "litestream"}}}, nil
}
func (a *Adapter) CheckpointReplicaAware(ctx context.Context, id core.DatabaseId, mode core.CheckpointMode) (*core.CheckpointReport, error) {
	return nil, unavailable("litestream.checkpoint")
}

// GuardrailEvidence is safe to attach to operator runbooks/audit evidence when
// out-of-band asynchronous DR is configured outside tenant-db correctness.
func (a *Adapter) GuardrailEvidence() core.JSONObject { return a.evidence() }

var _ core.ReplicationAdapter = (*Adapter)(nil)
