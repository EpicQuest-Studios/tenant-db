package postgres

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
)

func connectDirect(ctx context.Context, connURL string) (*pgx.Conn, error) {
	conn, err := pgx.Connect(ctx, connURL)
	if err != nil {
		return nil, classifyPGError("postgres.connect", err)
	}
	return conn, nil
}

const controlSchemaName = "tenantdb_control"

var controlSchemaTables = []string{
	"tenant_identity", "tenant_lifecycle", "tenant_schema_state", "schema_migration_catalog",
	"migration_permit", "erasure_checkpoint", "privacy_tombstone", "control_audit_event",
	"artifact_catalog", "download_grants", "erasure_propagation_receipt", "lifecycle_operations",
	// Legacy TypeScript phase-3 names are repaired rather than treated as a
	// partial-bootstrap fatal ownership conflict.
	"schema_worker_permits", "erasure_checkpoints", "erasure_tombstones",
}

var controlConnectionUtilizationDDL = []string{
	`CREATE OR REPLACE FUNCTION tenantdb_control.observed_connection_utilization()
		RETURNS TABLE(user_name text, application_name text, state text, connection_count bigint)
		LANGUAGE sql
		SECURITY DEFINER
		STABLE
		SET search_path = tenantdb_control, pg_catalog
		AS $$
			SELECT coalesce(usename,'')::text, coalesce(application_name,'')::text, coalesce(state,'')::text, count(*)::bigint
			FROM pg_catalog.pg_stat_activity
			WHERE backend_type = 'client backend'
			GROUP BY 1,2,3
		$$`,
	`ALTER FUNCTION tenantdb_control.observed_connection_utilization() OWNER TO tenantdb_admin`,
	`REVOKE ALL ON FUNCTION tenantdb_control.observed_connection_utilization() FROM PUBLIC`,
	`GRANT EXECUTE ON FUNCTION tenantdb_control.observed_connection_utilization() TO tenantdb_runtime, tenantdb_control, tenantdb_migrator`,
}

// controlSchemaDDL is the canonical database-local enforcement schema. Every
// statement is idempotent. The bootstrap operator first repairs schema/object
// ownership, then executes these as tenantdb_admin in one transaction, so a
// TypeScript-first or Go-first bootstrap converges to the same least-privilege
// shape instead of failing with TENANT_UNAUTHORIZED.
var controlSchemaDDL = []string{
	`CREATE TABLE IF NOT EXISTS tenantdb_control.tenant_lifecycle (
		tenant_key uuid PRIMARY KEY,
		state text NOT NULL CHECK (state IN (
			'provisioning','active','suspended','archiving','archived','restoring',
			'deleting','deleted','purging','purged','erasing','erased'
		)),
		lifecycle_generation bigint NOT NULL,
		schema_name text CHECK (schema_name IS NULL OR schema_name ~ '^t_[0-9a-f]{32}$'),
		record_version bigint NOT NULL,
		updated_at timestamptz NOT NULL DEFAULT now()
	)`,
	`CREATE TABLE IF NOT EXISTS tenantdb_control.tenant_identity (
		tenant_key uuid PRIMARY KEY,
		tenant_id text NOT NULL UNIQUE,
		isolation text NOT NULL CHECK (isolation IN ('postgres-query','postgres-schema')),
		idempotency_key text,
		created_at timestamptz NOT NULL DEFAULT now()
	)`,
	`ALTER TABLE tenantdb_control.tenant_identity ADD COLUMN IF NOT EXISTS idempotency_key text`,
	`CREATE TABLE IF NOT EXISTS tenantdb_control.tenant_schema_state (
		schema_unit_id text PRIMARY KEY,
		scope text NOT NULL CHECK (scope IN ('postgres-query-shared','postgres-schema')),
		schema_name text NOT NULL,
		target_version bigint NOT NULL,
		applied_version bigint,
		minimum_tolerated_version bigint NOT NULL,
		status text NOT NULL CHECK (status IN (
			'pending','claimed','reconciling','verifying','current',
			'failed-retryable','failed-final','blocked'
		)),
		schema_fingerprint text,
		claimed_by text,
		claim_token uuid,
		claim_expires_at timestamptz,
		lease_renewed_at timestamptz,
		attempts integer NOT NULL DEFAULT 0,
		last_error text,
		updated_at timestamptz NOT NULL DEFAULT now()
	)`,
	`ALTER TABLE tenantdb_control.tenant_schema_state DROP COLUMN IF EXISTS next_retry_at`,
	`CREATE TABLE IF NOT EXISTS tenantdb_control.schema_migration_catalog (
		schema_unit_id text PRIMARY KEY REFERENCES tenantdb_control.tenant_schema_state(schema_unit_id) ON DELETE CASCADE,
		desired_sql text NOT NULL,
		updated_at timestamptz NOT NULL DEFAULT now()
	)`,
	`CREATE TABLE IF NOT EXISTS tenantdb_control.migration_permit (
		permit_id smallint PRIMARY KEY CHECK (permit_id BETWEEN 1 AND 8),
		leased_by text,
		lease_token uuid,
		lease_expires_at timestamptz,
		updated_at timestamptz NOT NULL DEFAULT now()
	)`,
	`INSERT INTO tenantdb_control.migration_permit(permit_id)
		SELECT generate_series(1, 8) ON CONFLICT (permit_id) DO NOTHING`,
	`CREATE TABLE IF NOT EXISTS tenantdb_control.erasure_checkpoint (
		erasure_id uuid NOT NULL,
		tenant_key uuid NOT NULL,
		table_name text NOT NULL,
		scope text NOT NULL CHECK (scope IN ('tenant','data-subject')),
		state text NOT NULL CHECK (state IN ('completed')),
		rows_affected bigint NOT NULL,
		updated_at timestamptz NOT NULL DEFAULT now(),
		PRIMARY KEY (erasure_id, table_name, scope)
	)`,
	`CREATE TABLE IF NOT EXISTS tenantdb_control.privacy_tombstone (
		erasure_id uuid PRIMARY KEY,
		tenant_key uuid,
		data_subject_ref_hash text,
		scope text NOT NULL CHECK (scope IN ('tenant','data-subject')),
		suppression_required_until timestamptz NOT NULL,
		evidence_hash text NOT NULL CHECK (evidence_hash ~ '^[0-9a-f]{64}$'),
		completed_at timestamptz NOT NULL,
		record_version bigint NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS privacy_tombstone_tenant_idx ON tenantdb_control.privacy_tombstone(tenant_key)`,
	`CREATE TABLE IF NOT EXISTS tenantdb_control.artifact_catalog (
		artifact_id text PRIMARY KEY,
		tenant_key uuid,
		purpose text NOT NULL,
		state text NOT NULL CHECK (state IN ('staging','published','available','expired','purge-pending','purged','failed')),
		locator_uri text NOT NULL,
		manifest_sha256 text NOT NULL,
		retention_class text NOT NULL,
		retain_until timestamptz,
		created_at timestamptz NOT NULL DEFAULT now(),
		validated_at timestamptz,
		purged_at timestamptz,
		record_version bigint NOT NULL DEFAULT 1
	)`,
	`CREATE INDEX IF NOT EXISTS artifact_catalog_tenant_idx ON tenantdb_control.artifact_catalog(tenant_key)`,
	`ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS purpose text`,
	`ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS state text`,
	`ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS locator_uri text`,
	`ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS retain_until timestamptz`,
	`ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS created_at timestamptz`,
	`ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS validated_at timestamptz`,
	`ALTER TABLE tenantdb_control.artifact_catalog ADD COLUMN IF NOT EXISTS purged_at timestamptz`,
	`DO $$
	BEGIN
		IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='tenantdb_control' AND table_name='artifact_catalog' AND column_name='artifact_kind') THEN
			ALTER TABLE tenantdb_control.artifact_catalog
				ALTER COLUMN artifact_kind DROP NOT NULL,
				ALTER COLUMN format_version DROP NOT NULL,
				ALTER COLUMN payload_sha256 DROP NOT NULL,
				ALTER COLUMN encryption_mode DROP NOT NULL,
				ALTER COLUMN produced_by DROP NOT NULL,
				ALTER COLUMN produced_at DROP NOT NULL,
				ALTER COLUMN immutable DROP NOT NULL;
		END IF;
	END $$`,
	`CREATE TABLE IF NOT EXISTS tenantdb_control.erasure_propagation_receipt (
		erasure_id uuid NOT NULL,
		tenant_key uuid NOT NULL,
		copy_class text NOT NULL,
		state text NOT NULL CHECK (state IN ('pending','in-progress','completed','blocked','not-applicable','retention-exception')),
		evidence_ref text NOT NULL,
		receipt_hash text NOT NULL CHECK (receipt_hash ~ '^[0-9a-f]{64}$'),
		retention_exception_expires_at timestamptz,
		verified_at timestamptz NOT NULL,
		created_at timestamptz NOT NULL DEFAULT now(),
		PRIMARY KEY (erasure_id, copy_class)
	)`,
	`CREATE TABLE IF NOT EXISTS tenantdb_control.download_grants (
		grant_id text PRIMARY KEY,
		artifact_id text NOT NULL,
		tenant_key uuid NOT NULL,
		state text NOT NULL CHECK (state IN ('active','expired','revoked','exhausted','purged')),
		requester_ref text NOT NULL,
		delivery text NOT NULL CHECK (delivery IN ('application-mediated','signed-url')),
		expires_at timestamptz NOT NULL,
		max_downloads integer,
		download_count integer NOT NULL DEFAULT 0,
		created_at timestamptz NOT NULL DEFAULT now(),
		last_downloaded_at timestamptz,
		revoked_at timestamptz,
		record_version bigint NOT NULL DEFAULT 1
	)`,
	`CREATE TABLE IF NOT EXISTS tenantdb_control.lifecycle_operations (
		operation_id uuid PRIMARY KEY,
		idempotency_key text NOT NULL,
		tenant_key uuid NOT NULL,
		tenant_id_hash text,
		kind text NOT NULL CHECK (kind IN ('provision','suspend','resume','archive','restore','export','delete','purge','erase')),
		state text NOT NULL CHECK (state IN ('pending','running','blocked','waiting-approval','completed','failed','cancelled')),
		prior_tenant_state text,
		target_tenant_state text,
		checkpoint_json text,
		error_code text,
		actor_ref text NOT NULL,
		reason text NOT NULL,
		approval_ref text,
		created_at timestamptz NOT NULL DEFAULT now(),
		updated_at timestamptz NOT NULL DEFAULT now(),
		completed_at timestamptz,
		record_version bigint NOT NULL DEFAULT 1,
		UNIQUE (kind, tenant_key, idempotency_key)
	)`,
	`ALTER TABLE tenantdb_control.lifecycle_operations ADD COLUMN IF NOT EXISTS tenant_id_hash text`,
	`ALTER TABLE tenantdb_control.lifecycle_operations ADD COLUMN IF NOT EXISTS prior_tenant_state text`,
	`ALTER TABLE tenantdb_control.lifecycle_operations ADD COLUMN IF NOT EXISTS error_code text`,
	`ALTER TABLE tenantdb_control.lifecycle_operations ADD COLUMN IF NOT EXISTS approval_ref text`,
	`ALTER TABLE tenantdb_control.lifecycle_operations ADD COLUMN IF NOT EXISTS completed_at timestamptz`,
	`ALTER TABLE tenantdb_control.lifecycle_operations ADD COLUMN IF NOT EXISTS record_version bigint NOT NULL DEFAULT 1`,
	`ALTER TABLE tenantdb_control.lifecycle_operations ALTER COLUMN operation_id TYPE uuid USING operation_id::uuid`,
	`ALTER TABLE tenantdb_control.lifecycle_operations DROP CONSTRAINT IF EXISTS lifecycle_operations_idempotency_key_key`,
	`CREATE UNIQUE INDEX IF NOT EXISTS lifecycle_operations_kind_tenant_key_idempotency_key_idx ON tenantdb_control.lifecycle_operations(kind,tenant_key,idempotency_key)`,
	`CREATE TABLE IF NOT EXISTS tenantdb_control.control_audit_event (
		event_id text PRIMARY KEY,
		event_type text NOT NULL,
		actor_ref text NOT NULL,
		tenant_key uuid,
		operation_id text,
		artifact_id text,
		outcome text NOT NULL,
		reason text,
		evidence_hash text,
		created_at timestamptz NOT NULL,
		privacy_class text NOT NULL
	)`,
	`CREATE OR REPLACE VIEW tenantdb_control.tenant_lifecycle_guard AS
		SELECT tenant_key, state, lifecycle_generation, schema_name, record_version, updated_at
		FROM tenantdb_control.tenant_lifecycle`,
	`REVOKE ALL ON ALL TABLES IN SCHEMA tenantdb_control FROM tenantdb_runtime`,
	`GRANT USAGE ON SCHEMA tenantdb_control TO tenantdb_runtime, tenantdb_migrator, tenantdb_control, tenantdb_auditor`,
	`GRANT SELECT ON tenantdb_control.tenant_lifecycle TO tenantdb_runtime, tenantdb_migrator, tenantdb_auditor`,
	`GRANT SELECT ON tenantdb_control.tenant_lifecycle_guard TO tenantdb_runtime, tenantdb_migrator, tenantdb_auditor`,
	`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA tenantdb_control TO tenantdb_control`,
	`GRANT SELECT, INSERT, UPDATE ON tenantdb_control.tenant_schema_state TO tenantdb_migrator`,
	`GRANT SELECT, INSERT, UPDATE ON tenantdb_control.schema_migration_catalog TO tenantdb_migrator`,
	`GRANT SELECT, UPDATE ON tenantdb_control.migration_permit TO tenantdb_migrator`,
	`GRANT SELECT ON tenantdb_control.tenant_identity TO tenantdb_auditor`,
	`GRANT SELECT ON tenantdb_control.tenant_schema_state TO tenantdb_auditor`,
	`GRANT SELECT ON tenantdb_control.erasure_checkpoint TO tenantdb_auditor`,
	`GRANT SELECT ON tenantdb_control.privacy_tombstone TO tenantdb_auditor`,
	`GRANT SELECT ON tenantdb_control.control_audit_event TO tenantdb_auditor`,
	`GRANT SELECT ON tenantdb_control.artifact_catalog TO tenantdb_auditor`,
	`GRANT SELECT ON tenantdb_control.download_grants TO tenantdb_auditor`,
	`GRANT SELECT ON tenantdb_control.erasure_propagation_receipt TO tenantdb_auditor`,
	`GRANT SELECT ON tenantdb_control.lifecycle_operations TO tenantdb_auditor`,
	`ALTER DEFAULT PRIVILEGES FOR ROLE tenantdb_admin IN SCHEMA tenantdb_control GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO tenantdb_control`,
	`ALTER DEFAULT PRIVILEGES FOR ROLE tenantdb_admin IN SCHEMA tenantdb_control GRANT SELECT ON TABLES TO tenantdb_auditor`,
}

// InstallControlSchema installs or converges the database-local enforcement
// schema using an out-of-band operator connection. Ownership repair is explicit
// and idempotent; if the operator is not privileged enough to repair a foreign
// control schema, PostgreSQL fails closed before tenant traffic is admitted.
func InstallControlSchema(ctx context.Context, adminURL string) error {
	op := "postgres.control-schema.install"
	conn, err := connectDirect(ctx, adminURL)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS tenantdb_control`); err != nil {
		return classifyPGError(op, err)
	}
	if _, err := conn.Exec(ctx, `ALTER SCHEMA tenantdb_control OWNER TO tenantdb_admin`); err != nil {
		return core.WrapError(core.ErrorCodeTenantUnauthorized, op, "tenantdb_control schema ownership cannot be converged to tenantdb_admin", false, err)
	}
	for _, table := range controlSchemaTables {
		if _, err := conn.Exec(ctx, `ALTER TABLE IF EXISTS tenantdb_control.`+table+` OWNER TO tenantdb_admin`); err != nil {
			return core.WrapError(core.ErrorCodeTenantUnauthorized, op, "tenantdb_control table ownership cannot be converged to tenantdb_admin", false, err)
		}
	}
	if _, err := conn.Exec(ctx, `ALTER VIEW IF EXISTS tenantdb_control.tenant_lifecycle_guard OWNER TO tenantdb_admin`); err != nil {
		return classifyPGError(op, err)
	}
	for _, statement := range controlConnectionUtilizationDDL {
		if _, err := conn.Exec(ctx, statement); err != nil {
			return classifyPGError(op, err)
		}
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return classifyPGError(op, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if _, err := tx.Exec(ctx, `SET LOCAL ROLE tenantdb_admin`); err != nil {
		return classifyPGError(op, err)
	}
	for _, statement := range controlSchemaDDL {
		if _, err := tx.Exec(ctx, statement); err != nil {
			return classifyPGError(op, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return classifyPGError(op, err)
	}
	committed = true
	return nil
}

// BootstrapPostgreSQL applies roles and the control schema in the correct order.
// The URL must be an out-of-band operator/superuser URL and is never persisted.
func BootstrapPostgreSQL(ctx context.Context, adminURL string) error {
	if err := ApplyRoleMigration(ctx, adminURL); err != nil {
		return err
	}
	return InstallControlSchema(ctx, adminURL)
}

type Tenant struct {
	TenantID            core.TenantId
	TenantKey           core.TenantKey
	Isolation           core.IsolationMode
	State               core.TenantLifecycleState
	SchemaName          string
	LifecycleGeneration int64
	RecordVersion       int64
	UpdatedAt           time.Time
}

type ProvisionRequest struct {
	TenantID                      core.TenantId
	Isolation                     core.IsolationMode
	IdempotencyKey                string
	DesiredSchemaSQL              string
	TargetSchemaVersion           int64
	MinimumToleratedSchemaVersion int64
	ClusterDatabaseRef            string
	Inventory                     *core.TenantDataInventory
}

// ControlPlane is the privileged lifecycle/control facade. It never exposes
// tenant traffic APIs and uses the tightly controlled tenantdb_control pool.
type ControlPlane struct {
	cluster *Cluster
}

func (c *Cluster) ControlPlane() *ControlPlane {
	return &ControlPlane{cluster: c}
}

func scanTenantLifecycle(row pgx.Row) (*Tenant, error) {
	var tenant Tenant
	var schemaName *string
	if err := row.Scan(&tenant.TenantKey, &tenant.State, &tenant.LifecycleGeneration, &schemaName, &tenant.RecordVersion, &tenant.UpdatedAt); err != nil {
		return nil, err
	}
	if schemaName != nil {
		tenant.SchemaName = *schemaName
	}
	return &tenant, nil
}

// GetTenantByKey reads control-plane tenant state. It does not emit the raw
// external TenantId into logs/metrics.
func (cp *ControlPlane) GetTenantByKey(ctx context.Context, key core.TenantKey) (*Tenant, error) {
	op := "postgres.control.tenant.get"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if err := key.Validate(); err != nil {
		return nil, err
	}
	tenant, err := scanTenantLifecycle(cp.cluster.control.pool.QueryRow(ctx, `SELECT tenant_key, state, lifecycle_generation, schema_name, record_version, updated_at
		FROM tenantdb_control.tenant_lifecycle WHERE tenant_key = $1::uuid`, string(key)))
	if err != nil {
		if err.Error() == "no rows in result set" {
			return nil, core.NewError(core.ErrorCodeTenantNotFound, op, "tenant lifecycle row does not exist", false)
		}
		return nil, classifyPGError(op, err)
	}
	var tenantID string
	var isolation string
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT tenant_id, isolation FROM tenantdb_control.tenant_identity WHERE tenant_key = $1::uuid`, string(key)).Scan(&tenantID, &isolation); err == nil {
		tenant.TenantID = core.TenantId(tenantID)
		tenant.Isolation = core.IsolationMode(isolation)
	}
	return tenant, nil
}

func (cp *ControlPlane) ResolveTenantKey(ctx context.Context, tenantID core.TenantId) (core.TenantKey, error) {
	op := "postgres.control.tenant.resolve"
	if err := tenantID.Validate(); err != nil {
		return "", err
	}
	if err := cp.cluster.validateOpen(op); err != nil {
		return "", err
	}
	var key string
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT tenant_key FROM tenantdb_control.tenant_identity WHERE tenant_id = $1`, string(tenantID)).Scan(&key); err != nil {
		if err.Error() == "no rows in result set" {
			return "", core.NewError(core.ErrorCodeTenantNotFound, op, "tenant identity mapping does not exist", false)
		}
		return "", classifyPGError(op, err)
	}
	return core.ParseTenantKey(key)
}

func schemaUnitForTenant(tenantKey core.TenantKey, schemaName string) (core.SchemaUnitId, error) {
	if err := ValidateSchemaName(schemaName); err != nil {
		return "", err
	}
	return core.SchemaUnitId("postgres-schema/" + schemaName), nil
}

// ProvisionTenant performs control registration and synchronous initial schema
// reconciliation before activation. Re-provisioning the same external TenantId
// is idempotent only when the isolation mode matches; erasure recreation is a
// separate explicitly approved operation so a tombstone can never be bypassed accidentally.
func (cp *ControlPlane) ProvisionTenant(ctx context.Context, req ProvisionRequest) (*Tenant, error) {
	op := "postgres.control.tenant.provision"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if err := req.TenantID.Validate(); err != nil {
		return nil, err
	}
	if req.Isolation != core.IsolationPostgresQuery && req.Isolation != core.IsolationPostgresSchema {
		return nil, fmt.Errorf("isolation must be postgres-query or postgres-schema")
	}
	if req.TargetSchemaVersion < 0 || req.MinimumToleratedSchemaVersion < 0 || req.MinimumToleratedSchemaVersion > req.TargetSchemaVersion {
		return nil, fmt.Errorf("invalid schema version bounds")
	}
	if existing, err := cp.ResolveTenantKey(ctx, req.TenantID); err == nil {
		tenant, getErr := cp.GetTenantByKey(ctx, existing)
		if getErr != nil {
			return nil, getErr
		}
		if tenant.Isolation != req.Isolation {
			return nil, core.NewError(core.ErrorCodeProvisioningBlocked, op, "tenant identity already exists with a different isolation mode", false)
		}
		return tenant, nil
	} else if !core.IsCode(err, core.ErrorCodeTenantNotFound) {
		return nil, err
	}
	key, err := core.NewTenantKey()
	if err != nil {
		return nil, err
	}
	schemaName := ""
	if req.Isolation == core.IsolationPostgresSchema {
		schemaName, err = SchemaNameForTenantKey(key)
		if err != nil {
			return nil, err
		}
	}
	tx, err := cp.cluster.control.pool.Begin(ctx)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.tenant_identity(tenant_key, tenant_id, isolation, idempotency_key)
		VALUES($1::uuid, $2, $3, $4)`, string(key), string(req.TenantID), string(req.Isolation), nullIfEmpty(req.IdempotencyKey)); err != nil {
		return nil, classifyPGError(op, err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.tenant_lifecycle(tenant_key, state, lifecycle_generation, schema_name, record_version)
		VALUES($1::uuid, 'provisioning', 1, $2, 1)`, string(key), nullableString(schemaName)); err != nil {
		return nil, classifyPGError(op, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, classifyPGError(op, err)
	}
	committed = true
	if req.Isolation == core.IsolationPostgresSchema {
		if err := cp.EnsureSchemaNamespace(ctx, schemaName); err != nil {
			return nil, err
		}
		if strings.TrimSpace(req.DesiredSchemaSQL) != "" {
			unit, _ := schemaUnitForTenant(key, schemaName)
			_, err = cp.ReconcileSchemaUnit(ctx, SchemaReconcileRequest{
				SchemaUnitID: unit, Scope: core.SchemaUnitScopePostgresSchema, SchemaName: schemaName,
				DesiredSQL: req.DesiredSchemaSQL, TargetSchemaVersion: maxInt64(1, req.TargetSchemaVersion),
				MinimumToleratedSchemaVersion: req.MinimumToleratedSchemaVersion,
			})
			if err != nil {
				return nil, err
			}
		}
	} else if strings.TrimSpace(req.DesiredSchemaSQL) != "" {
		ref := req.ClusterDatabaseRef
		if ref == "" {
			ref = "tenantdb"
		}
		_, err = cp.ReconcileSchemaUnit(ctx, SchemaReconcileRequest{
			SchemaUnitID: core.SchemaUnitId("postgres-query/" + ref), Scope: core.SchemaUnitScopePostgresQueryShared,
			SchemaName: "public", DesiredSQL: req.DesiredSchemaSQL,
			TargetSchemaVersion: maxInt64(1, req.TargetSchemaVersion), MinimumToleratedSchemaVersion: req.MinimumToleratedSchemaVersion, Inventory: req.Inventory,
		})
		if err != nil {
			return nil, err
		}
	}
	return cp.activateProvisionedTenant(ctx, key, req)
}

// validateTenantSchemaObjectGovernance is the activation-time invariant for a
// SCHEMA tenant namespace. It deliberately fails closed rather than treating
// reconciliation warnings as sufficient evidence: every independently owned
// object class in the schema must be centrally owned, extension objects must
// remain in their reviewed shared namespace, mutable roles must not gain
// destructive table rights, SECURITY DEFINER functions must be centrally owned
// and non-executable by runtime/control, and default privileges must not
// reintroduce forbidden grants for future objects.
func validateTenantSchemaObjectGovernance(ctx context.Context, tx pgx.Tx, schemaName string) error {
	op := "postgres.control.schema-object-governance"
	queries := []struct {
		finding string
		sql     string
	}{
		{"tenant schema contains objects not owned by tenantdb_owner", `SELECT count(*) FROM (
			SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind IN ('r','p','v','m','S','f') AND pg_get_userbyid(c.relowner)<>'tenantdb_owner'
			UNION ALL SELECT p.oid FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1 AND pg_get_userbyid(p.proowner)<>'tenantdb_owner'
			UNION ALL SELECT t.oid FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname=$1 AND pg_get_userbyid(t.typowner)<>'tenantdb_owner'
			UNION ALL SELECT co.oid FROM pg_collation co JOIN pg_namespace n ON n.oid=co.collnamespace WHERE n.nspname=$1 AND pg_get_userbyid(co.collowner)<>'tenantdb_owner'
			UNION ALL SELECT op.oid FROM pg_operator op JOIN pg_namespace n ON n.oid=op.oprnamespace WHERE n.nspname=$1 AND pg_get_userbyid(op.oprowner)<>'tenantdb_owner'
		) drift`},
		{"tenant schema contains extension-owned objects", `SELECT count(*) FROM (
			SELECT d.objid FROM pg_depend d JOIN pg_class c ON c.oid=d.objid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE d.deptype='e' AND n.nspname=$1
			UNION ALL SELECT d.objid FROM pg_depend d JOIN pg_proc p ON p.oid=d.objid JOIN pg_namespace n ON n.oid=p.pronamespace WHERE d.deptype='e' AND n.nspname=$1
			UNION ALL SELECT d.objid FROM pg_depend d JOIN pg_type t ON t.oid=d.objid JOIN pg_namespace n ON n.oid=t.typnamespace WHERE d.deptype='e' AND n.nspname=$1
		) extension_objects`},
		{"tenant schema contains unsupported foreign tables", `SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind='f'`},
		{"runtime/control destructive table grants detected", `SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace CROSS JOIN LATERAL aclexplode(c.relacl) acl JOIN pg_roles grantee ON grantee.oid=acl.grantee WHERE n.nspname=$1 AND c.relkind IN ('r','p') AND grantee.rolname IN ('tenantdb_runtime','tenantdb_control') AND acl.privilege_type IN ('TRUNCATE','REFERENCES','TRIGGER')`},
		{"security-definer governance drift detected", `SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1 AND p.prosecdef AND (pg_get_userbyid(p.proowner)<>'tenantdb_owner' OR p.proacl IS NULL OR EXISTS(SELECT 1 FROM aclexplode(p.proacl) acl JOIN pg_roles r ON r.oid=acl.grantee WHERE acl.privilege_type='EXECUTE' AND r.rolname IN ('tenantdb_runtime','tenantdb_control','public')))`},
		{"function execute drift detected", `SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1 AND (p.proacl IS NULL OR EXISTS(SELECT 1 FROM aclexplode(p.proacl) acl JOIN pg_roles r ON r.oid=acl.grantee WHERE acl.privilege_type='EXECUTE' AND r.rolname IN ('tenantdb_runtime','tenantdb_control')))`},
		{"sequence ownership or destructive privilege drift detected", `SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind='S' AND (pg_get_userbyid(c.relowner)<>'tenantdb_owner' OR EXISTS(SELECT 1 FROM aclexplode(c.relacl) acl JOIN pg_roles r ON r.oid=acl.grantee WHERE r.rolname IN ('tenantdb_runtime','tenantdb_control') AND acl.privilege_type NOT IN ('SELECT','USAGE')))`},
		{"default privileges reintroduce forbidden mutable-role rights", `SELECT count(*) FROM pg_default_acl d JOIN pg_namespace n ON n.oid=d.defaclnamespace CROSS JOIN LATERAL aclexplode(d.defaclacl) acl JOIN pg_roles r ON r.oid=acl.grantee WHERE n.nspname=$1 AND r.rolname IN ('tenantdb_runtime','tenantdb_control') AND (acl.privilege_type IN ('TRUNCATE','REFERENCES','TRIGGER') OR (d.defaclobjtype='f' AND acl.privilege_type='EXECUTE'))`},
	}
	for _, check := range queries {
		var count int
		if err := tx.QueryRow(ctx, check.sql, schemaName).Scan(&count); err != nil {
			return classifyPGError(op, err)
		}
		if count != 0 {
			return core.NewError(core.ErrorCodeProvisioningBlocked, op, check.finding, false)
		}
	}
	return nil
}

// activateProvisionedTenant is the validated provisioning boundary: it takes the
// tenant lifecycle advisory lock, proves the expected schema/reconciliation and
// ownership evidence, then performs the provisioning -> active CAS inside one
// control transaction. Provisioning never ends through an unvalidated bare UPDATE.
func (cp *ControlPlane) activateProvisionedTenant(ctx context.Context, key core.TenantKey, req ProvisionRequest) (*Tenant, error) {
	op := "postgres.control.tenant.activate"
	if req.Isolation == core.IsolationPostgresQuery && strings.TrimSpace(req.DesiredSchemaSQL) != "" && req.Inventory == nil {
		return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "QUERY provisioning cannot activate before inventory-backed RLS validation", false)
	}
	if req.Isolation == core.IsolationPostgresQuery && req.Inventory != nil {
		if err := cp.enforceQueryTableSecurity(ctx, *req.Inventory); err != nil {
			return nil, err
		}
		if _, err := cp.VerifyRLS(ctx, *req.Inventory); err != nil {
			return nil, err
		}
	}
	lockKey, err := LifecycleAdvisoryLockKey(key)
	if err != nil {
		return nil, err
	}
	tx, err := cp.cluster.control.pool.Begin(ctx)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1::bigint)", lockKey); err != nil {
		return nil, classifyPGError(op, err)
	}
	var state string
	var version int64
	if err := tx.QueryRow(ctx, `SELECT state,record_version FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid FOR UPDATE`, string(key)).Scan(&state, &version); err != nil {
		return nil, classifyPGError(op, err)
	}
	if state != string(core.TenantProvisioning) {
		return nil, lifecycleStateError(op, core.TenantLifecycleState(state))
	}
	if req.Isolation == core.IsolationPostgresSchema {
		schemaName, _ := SchemaNameForTenantKey(key)
		var unsafe int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM pg_namespace n WHERE n.nspname=$1 AND pg_get_userbyid(n.nspowner)<>'tenantdb_owner'`, schemaName).Scan(&unsafe); err != nil {
			return nil, classifyPGError(op, err)
		}
		if unsafe != 0 {
			return nil, core.NewError(core.ErrorCodeProvisioningBlocked, op, "tenant schema ownership validation failed before activation", false)
		}
		if err := validateTenantSchemaObjectGovernance(ctx, tx, schemaName); err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(req.DesiredSchemaSQL) != "" {
		unit := core.SchemaUnitId("postgres-query/" + req.ClusterDatabaseRef)
		if req.ClusterDatabaseRef == "" {
			unit = "postgres-query/tenantdb"
		}
		if req.Isolation == core.IsolationPostgresSchema {
			schemaName, _ := SchemaNameForTenantKey(key)
			unit, _ = schemaUnitForTenant(key, schemaName)
		}
		var status string
		var applied *int64
		if err := tx.QueryRow(ctx, `SELECT status,applied_version FROM tenantdb_control.tenant_schema_state WHERE schema_unit_id=$1`, string(unit)).Scan(&status, &applied); err != nil {
			return nil, classifyPGError(op, err)
		}
		if status != "current" || applied == nil || *applied < maxInt64(1, req.TargetSchemaVersion) {
			return nil, core.NewError(core.ErrorCodeProvisioningBlocked, op, "schema reconciliation is not validated current before tenant activation", false)
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE tenantdb_control.tenant_lifecycle SET state='active',record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid AND record_version=$2 AND state='provisioning'`, string(key), version)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	if tag.RowsAffected() != 1 {
		return nil, core.NewError(core.ErrorCodeLifecycleOperationConflict, op, "tenant provisioning activation CAS conflict", true)
	}
	eventID, _ := core.NewUUIDv7()
	if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.control_audit_event(event_id,event_type,actor_ref,tenant_key,operation_id,outcome,created_at,privacy_class) VALUES($1,'postgres.provisioning.activated','tenantdb_control',$2::uuid,$1,'success',now(),'operational')`, eventID, string(key)); err != nil {
		return nil, classifyPGError(op, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, classifyPGError(op, err)
	}
	committed = true
	return cp.GetTenantByKey(ctx, key)
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func nullIfEmpty(value string) any { return nullableString(value) }

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// EnsureSchemaNamespace creates the centrally provisioned tenant schema owned
// by tenantdb_owner and grants only namespace usage to runtime/control. This is
// namespace isolation, not a hard runtime privilege boundary.
func (cp *ControlPlane) EnsureSchemaNamespace(ctx context.Context, schemaName string) error {
	op := "postgres.control.schema.ensure"
	if err := ValidateSchemaName(schemaName); err != nil {
		return err
	}
	quoted, err := QuoteIdentifier(schemaName)
	if err != nil {
		return err
	}
	conn, err := cp.cluster.migrator.pool.Acquire(ctx)
	if err != nil {
		return classifyPGError(op, err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+quoted+" AUTHORIZATION tenantdb_owner"); err != nil {
		return classifyPGError(op, err)
	}
	if _, err := conn.Exec(ctx, "GRANT USAGE ON SCHEMA "+quoted+" TO tenantdb_runtime, tenantdb_control, tenantdb_migrator"); err != nil {
		return classifyPGError(op, err)
	}
	for _, statement := range []string{
		"ALTER DEFAULT PRIVILEGES FOR ROLE tenantdb_owner IN SCHEMA " + quoted + " GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO tenantdb_runtime",
		"ALTER DEFAULT PRIVILEGES FOR ROLE tenantdb_owner IN SCHEMA " + quoted + " GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO tenantdb_control",
		"ALTER DEFAULT PRIVILEGES FOR ROLE tenantdb_owner IN SCHEMA " + quoted + " GRANT SELECT, USAGE ON SEQUENCES TO tenantdb_runtime",
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			return classifyPGError(op, err)
		}
	}
	var owner string
	if err := conn.QueryRow(ctx, `SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname=$1`, schemaName).Scan(&owner); err != nil {
		return classifyPGError(op, err)
	}
	if owner != "tenantdb_owner" {
		return core.NewError(core.ErrorCodeMigrationFailed, op, "tenant schema is not owned by tenantdb_owner", false)
	}
	return nil
}
