package postgres

import (
	"context"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

type PostgresDownloadGrant struct {
	GrantID       string
	ArtifactID    string
	TenantKey     core.TenantKey
	State         string
	ExpiresAt     time.Time
	DownloadCount int
}

func emitControlAuditEvent(ctx context.Context, c *ControlPlane, eventType string, actorRef string, outcome string, tenantKey core.TenantKey, artifactID string) error {
	eventID, err := core.NewUUIDv7()
	if err != nil {
		return err
	}
	var tenant any
	if tenantKey != "" {
		tenant = string(tenantKey)
	}
	var artifact any
	if artifactID != "" {
		artifact = artifactID
	}
	_, err = c.cluster.control.Exec(ctx, `INSERT INTO tenantdb_control.control_audit_event(event_id,event_type,actor_ref,tenant_key,operation_id,artifact_id,outcome,reason,evidence_hash,created_at,privacy_class)
		VALUES($1,$2,$3,$4::uuid,$5,$6,$7,$8,$9,now(),'pseudonymous') ON CONFLICT(event_id) DO NOTHING`,
		eventID, eventType, actorRef, tenant, nil, artifact, outcome, nil, nil)
	if err != nil {
		return classifyPGError("postgres.control-audit.emit", err)
	}
	return nil
}

func (c *ControlPlane) CreateDownloadGrant(ctx context.Context, artifactID string, tenantKey core.TenantKey, requesterRef string, expiresAt time.Time, maxDownloads int) (*PostgresDownloadGrant, error) {
	op := "postgres.download-grant.create"
	grantID, err := core.NewUUIDv7()
	if err != nil {
		return nil, err
	}
	var max any
	if maxDownloads > 0 {
		max = maxDownloads
	}
	if _, err := c.cluster.control.Exec(ctx, `INSERT INTO tenantdb_control.download_grants(grant_id,artifact_id,tenant_key,state,requester_ref,delivery,expires_at,max_downloads)
		VALUES($1,$2,$3::uuid,'active',$4,'application-mediated',$5,$6)`, grantID, artifactID, string(tenantKey), requesterRef, expiresAt, max); err != nil {
		return nil, classifyPGError(op, err)
	}
	if err := emitControlAuditEvent(ctx, c, "postgres.download-grant.create", requesterRef, "success", tenantKey, artifactID); err != nil {
		return nil, err
	}
	return &PostgresDownloadGrant{GrantID: grantID, ArtifactID: artifactID, TenantKey: tenantKey, State: "active", ExpiresAt: expiresAt, DownloadCount: 0}, nil
}

func (c *ControlPlane) ResolveDownloadGrant(ctx context.Context, grantID string) (*PostgresDownloadGrant, error) {
	op := "postgres.download-grant.resolve"
	var artifactID, tenantKeyText, state, requesterRef string
	var expiresAt time.Time
	var downloadCount int
	var maxDownloads *int
	err := c.cluster.control.QueryRow(ctx, `SELECT artifact_id,tenant_key::text,state,requester_ref,expires_at,download_count,max_downloads FROM tenantdb_control.download_grants WHERE grant_id=$1`, grantID).
		Scan(&artifactID, &tenantKeyText, &state, &requesterRef, &expiresAt, &downloadCount, &maxDownloads)
	if err != nil {
		return nil, core.NewError(core.ErrorCodeExportNotFound, op, "download grant does not exist", false)
	}
	if state == "purged" {
		return nil, core.NewError(core.ErrorCodeExportNotFound, op, "download grant does not exist", false)
	}
	if state == "expired" || !expiresAt.After(time.Now()) {
		_, _ = c.cluster.control.Exec(ctx, `UPDATE tenantdb_control.download_grants SET state='expired',record_version=record_version+1 WHERE grant_id=$1 AND state='active'`, grantID)
		return nil, core.NewError(core.ErrorCodeDownloadGrantExpired, op, "download grant is expired", false)
	}
	if state != "active" {
		return nil, core.NewError(core.ErrorCodeArtifactAccessDenied, op, "download grant is not active", false)
	}
	if maxDownloads != nil && downloadCount >= *maxDownloads {
		if _, err := c.cluster.control.Exec(ctx, `UPDATE tenantdb_control.download_grants SET state='exhausted',record_version=record_version+1 WHERE grant_id=$1`, grantID); err != nil {
			return nil, classifyPGError(op, err)
		}
		return nil, core.NewError(core.ErrorCodeArtifactAccessDenied, op, "download grant is exhausted", false)
	}
	if _, err := c.cluster.control.Exec(ctx, `UPDATE tenantdb_control.download_grants SET download_count=download_count+1,last_downloaded_at=now(),record_version=record_version+1 WHERE grant_id=$1`, grantID); err != nil {
		return nil, classifyPGError(op, err)
	}
	tenantKey := core.TenantKey(tenantKeyText)
	if err := emitControlAuditEvent(ctx, c, "postgres.download-grant.download", requesterRef, "success", tenantKey, artifactID); err != nil {
		return nil, err
	}
	return &PostgresDownloadGrant{GrantID: grantID, ArtifactID: artifactID, TenantKey: tenantKey, State: "active", ExpiresAt: expiresAt, DownloadCount: downloadCount + 1}, nil
}

func (c *ControlPlane) RevokeDownloadGrant(ctx context.Context, grantID string, actorRef string) error {
	if _, err := c.cluster.control.Exec(ctx, `UPDATE tenantdb_control.download_grants SET state='revoked',revoked_at=now(),record_version=record_version+1 WHERE grant_id=$1 AND state='active'`, grantID); err != nil {
		return classifyPGError("postgres.download-grant.revoke", err)
	}
	return emitControlAuditEvent(ctx, c, "postgres.download-grant.revoke", actorRef, "success", "", "")
}

func (c *ControlPlane) PurgeDownloadGrant(ctx context.Context, grantID string, actorRef string) error {
	if _, err := c.cluster.control.Exec(ctx, `UPDATE tenantdb_control.download_grants SET state='purged',record_version=record_version+1 WHERE grant_id=$1 AND state IN ('expired','revoked','exhausted')`, grantID); err != nil {
		return classifyPGError("postgres.download-grant.purge", err)
	}
	return emitControlAuditEvent(ctx, c, "postgres.download-grant.purge", actorRef, "success", "", "")
}
