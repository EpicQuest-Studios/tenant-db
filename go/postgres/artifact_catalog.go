package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

type artifactCatalogPublication struct {
	TenantKey      core.TenantKey
	ArtifactID     core.ArtifactId
	Purpose        core.ArtifactPurpose
	LocatorURI     string
	Manifest       core.TenantArtifactManifest
	RetentionClass string
	RetainUntil    *time.Time
	AuditEventType string
}

// catalogArtifactPublication records the authenticated artifact header and the
// export/archive audit event after the envelope bytes have been produced. The
// catalog row intentionally stores the canonical header digest, not a payload
// digest: payload authentication belongs to the tdba1 envelope itself.
func catalogArtifactPublication(ctx context.Context, cp *ControlPlane, input artifactCatalogPublication) error {
	op := "postgres.artifact-catalog.publish"
	if err := input.Purpose.Validate(); err != nil {
		return err
	}
	if err := input.TenantKey.Validate(); err != nil {
		return err
	}
	if input.ArtifactID == "" {
		return fmt.Errorf("artifact id must not be empty")
	}
	locator := input.LocatorURI
	if locator == "" {
		locator = "tenantdb-artifact://" + string(input.ArtifactID)
	}
	retentionClass := input.RetentionClass
	if retentionClass == "" {
		retentionClass = "tenant-data"
	}
	manifestSHA, err := core.ManifestHeaderSha256(input.Manifest)
	if err != nil {
		return err
	}
	tx, err := cp.cluster.control.pool.Begin(ctx)
	if err != nil {
		return classifyPGError(op, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.artifact_catalog(artifact_id,tenant_key,purpose,state,locator_uri,manifest_sha256,retention_class,retain_until,validated_at)
		VALUES($1,$2::uuid,$3,'available',$4,$5,$6,$7,now()) ON CONFLICT(artifact_id) DO NOTHING`,
		string(input.ArtifactID), string(input.TenantKey), string(input.Purpose), locator, manifestSHA, retentionClass, input.RetainUntil); err != nil {
		return classifyPGError(op, err)
	}
	eventID, err := core.NewUUIDv7()
	if err != nil {
		return err
	}
	eventType := input.AuditEventType
	if eventType == "" {
		eventType = "postgres.artifact.published"
	}
	if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.control_audit_event(event_id,event_type,actor_ref,tenant_key,operation_id,artifact_id,outcome,evidence_hash,created_at,privacy_class)
		VALUES($1,$2,'tenantdb_control',$3::uuid,$1,$4,'success',$5,now(),'pseudonymous') ON CONFLICT(event_id) DO NOTHING`,
		eventID, eventType, string(input.TenantKey), string(input.ArtifactID), manifestSHA); err != nil {
		return classifyPGError(op, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return classifyPGError(op, err)
	}
	committed = true
	return nil
}
