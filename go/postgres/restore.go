package postgres

import (
	"archive/tar"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

type QueryRestoreConflictPolicy string

const (
	RestoreFailOnExisting         QueryRestoreConflictPolicy = "fail-on-existing"
	RestoreReplaceAfterQuiescence QueryRestoreConflictPolicy = "replace-tenant-after-quiescence"
	RestoreImportAsNewTenant      QueryRestoreConflictPolicy = "import-as-new-tenant"
)

type QueryRestoreOptions struct {
	Policy          QueryRestoreConflictPolicy
	Inventory       core.TenantDataInventory
	TargetTenantID  core.TenantId
	KeyProvider     core.KeyProvider
	DataKey         []byte
	TempDir         string
	MaxPayloadBytes int64
}

type QueryRestoreResult struct {
	SourceTenantKey core.TenantKey
	TargetTenantKey core.TenantKey
	RowsRestored    int64
	Policy          QueryRestoreConflictPolicy
}

func extractTDBTAR1ToDisk(ctx context.Context, tarPath, dir string) (map[string]string, error) {
	f, err := os.Open(tarPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if _, err := core.ValidateTDBTAR1(f); err != nil {
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	tr := tar.NewReader(f)
	out := map[string]string{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if hdr == nil || hdr.Typeflag != tar.TypeReg {
			return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, "postgres.restore.extract", "unexpected tar member", false)
		}
		name := hdr.Name
		if strings.Contains(name, "..") || strings.HasPrefix(name, "/") {
			return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, "postgres.restore.extract", "unsafe tar member path", false)
		}
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return nil, err
		}
		w, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, err
		}
		_, copyErr := io.CopyN(w, tr, hdr.Size)
		closeErr := w.Close()
		if copyErr != nil {
			return nil, copyErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		out[name] = path
		if err := core.ContextError("postgres.restore.extract", ctx.Err()); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func sha256File(path string) (int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return 0, "", err
	}
	return n, hex.EncodeToString(h.Sum(nil)), nil
}

func randomStagingSchema() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "tdb_restore_" + hex.EncodeToString(b[:])
}

func createStagingAndLoad(ctx context.Context, cp *ControlPlane, bundle copyBundleManifest, files map[string]string, staging string) (int64, error) {
	op := "postgres.restore.stage"
	conn, err := cp.cluster.control.pool.Acquire(ctx)
	if err != nil {
		return 0, classifyPGError(op, err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+mustQuote(staging)); err != nil {
		return 0, classifyPGError(op, err)
	}
	var total int64
	for _, table := range bundle.Tables {
		if err := func() error {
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
			sourceQ, err := QuoteQualifiedIdentifier(table.Schema, table.Table)
			if err != nil {
				return err
			}
			stageQ, err := QuoteQualifiedIdentifier(staging, table.Table)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, "CREATE TABLE "+stageQ+" (LIKE "+sourceQ+" INCLUDING ALL)"); err != nil {
				return classifyPGError(op, err)
			}
			quoted := make([]string, len(table.Columns))
			for i, c := range table.Columns {
				quoted[i] = mustQuote(c)
			}
			path := files[table.Member]
			if path == "" {
				return core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact table member is missing", false)
			}
			n, digest, err := sha256File(path)
			if err != nil {
				return err
			}
			if n != table.ByteLength || digest != table.Sha256 {
				return core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact table member checksum mismatch", false)
			}
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			copySQL := "COPY " + stageQ + " (" + strings.Join(quoted, ",") + ") FROM STDIN WITH (FORMAT csv, HEADER true, NULL '\\N')"
			tag, copyErr := conn.Conn().PgConn().CopyFrom(ctx, f, copySQL)
			closeErr := f.Close()
			if copyErr != nil {
				return classifyPGError(op, copyErr)
			}
			if closeErr != nil {
				return closeErr
			}
			if tag.RowsAffected() != table.RowCount {
				return core.NewError(core.ErrorCodeArtifactCorrupt, op, "restored row count does not match artifact manifest", false)
			}
			if err := tx.Commit(ctx); err != nil {
				return classifyPGError(op, err)
			}
			committed = true
			total += tag.RowsAffected()
			return nil
		}(); err != nil {
			return 0, err
		}
	}
	return total, nil
}

// RestoreQueryTenant validates the artifact, loads staging tables first, and
// publishes through an explicit conflict policy. It never blindly overwrites tenant rows.
func (cp *ControlPlane) RestoreQueryTenant(ctx context.Context, src io.Reader, options QueryRestoreOptions) (*QueryRestoreResult, error) {
	op := "postgres.restore.query"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if src == nil {
		return nil, fmt.Errorf("restore source must not be nil")
	}
	if options.Policy == "" {
		options.Policy = RestoreFailOnExisting
	}
	if options.Policy != RestoreFailOnExisting && options.Policy != RestoreReplaceAfterQuiescence && options.Policy != RestoreImportAsNewTenant {
		return nil, fmt.Errorf("unknown query restore conflict policy")
	}
	tempRoot := options.TempDir
	if tempRoot == "" {
		tempRoot = os.TempDir()
	}
	work, err := os.MkdirTemp(tempRoot, "tenantdb-pg-restore-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	tarPath := filepath.Join(work, "payload.tar")
	tarOut, err := os.OpenFile(tarPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	readResult, readErr := core.ReadEnvelope(ctx, src, tarOut, core.EnvelopeReadOptions{KeyProvider: options.KeyProvider, DataKey: options.DataKey, MaxPayloadBytes: options.MaxPayloadBytes})
	closeErr := tarOut.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if readResult.Manifest.ArtifactKind != core.ArtifactKindPostgresCopyBundle {
		return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, op, "artifact kind is not postgres-copy-bundle", false)
	}
	files, err := extractTDBTAR1ToDisk(ctx, tarPath, work)
	if err != nil {
		return nil, err
	}
	manifestBytes, err := os.ReadFile(files["manifest.json"])
	if err != nil {
		return nil, err
	}
	if len(manifestBytes) > 1024*1024 {
		return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, op, "bundle manifest exceeds bound", false)
	}
	bundle, decodeErr := decodeCopyBundleManifest(manifestBytes)
	if decodeErr != nil {
		return nil, core.WrapError(core.ErrorCodeArtifactCorrupt, op, "bundle manifest is malformed or unsupported", false, decodeErr)
	}
	if bundle.TenantKey.Validate() != nil || bundle.SnapshotID == "" {
		return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, op, "unsupported copy bundle manifest", false)
	}
	if bundle.ArtifactID == "" || bundle.ArtifactID != readResult.Manifest.ArtifactId {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact envelope id does not match the authenticated bundle manifest", false)
	}
	if readResult.Manifest.TenantKey == nil || *readResult.Manifest.TenantKey != bundle.TenantKey || readResult.Manifest.Engine != core.EnginePostgres || readResult.Manifest.Isolation != core.IsolationPostgresQuery {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact envelope tenant or engine scope does not match the authenticated bundle manifest", false)
	}
	if len(files) != len(bundle.Tables)+1 {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "copy bundle contains unexpected members", false)
	}
	for i, table := range bundle.Tables {
		expectedMember := fmt.Sprintf("tables/%06d.csv", i+1)
		if table.Member != expectedMember || files[expectedMember] == "" || files["manifest.json"] == "" {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "copy bundle ordinal table members are malformed", false)
		}
		if core.ValidateSchemaFingerprint(table.Sha256) != nil || len(table.Columns) == 0 {
			return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, op, "copy bundle table evidence is malformed", false)
		}
	}
	if bundle.InventoryVersion != options.Inventory.InventoryVersion {
		return nil, core.NewError(core.ErrorCodeMigrationFailed, op, "artifact inventory version is incompatible", false)
	}
	for _, table := range bundle.Tables {
		for _, identifier := range append([]string{table.Schema, table.Table}, table.Columns...) {
			if _, err := QuoteIdentifier(identifier); err != nil {
				return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, op, "artifact contains an unsafe SQL identifier", false)
			}
		}
	}
	var tombstones int
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM tenantdb_control.privacy_tombstone WHERE tenant_key=$1::uuid AND suppression_required_until > now()`, string(bundle.TenantKey)).Scan(&tombstones); err != nil {
		return nil, classifyPGError(op, err)
	}
	if tombstones != 0 {
		return nil, core.NewError(core.ErrorCodeRestoreAfterErasure, op, "restore of an erased tenant incarnation is forbidden", false)
	}
	staging := randomStagingSchema()
	rows, err := createStagingAndLoad(ctx, cp, bundle, files, staging)
	if err != nil {
		// Remove a partially created staging schema even when failure occurred before
		// normal cleanup registration; ignore conflicts because creation may not
		// have reached the CREATE SCHEMA statement.
		ctx2, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = cp.cluster.control.pool.Exec(ctx2, "DROP SCHEMA IF EXISTS "+mustQuote(staging)+" CASCADE")
		cancel()
		return nil, err
	}
	defer func() {
		ctx2, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = cp.cluster.control.pool.Exec(ctx2, "DROP SCHEMA IF EXISTS "+mustQuote(staging)+" CASCADE")
	}()
	targetKey := bundle.TenantKey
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
	lockKey, err := LifecycleAdvisoryLockKey(bundle.TenantKey)
	if err != nil {
		return nil, err
	}
	if options.Policy != RestoreImportAsNewTenant {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1::bigint)", lockKey); err != nil {
			return nil, classifyPGError(op, err)
		}
		var existingRows int64
		for _, table := range bundle.Tables {
			q, _ := QuoteQualifiedIdentifier(table.Schema, table.Table)
			var n int64
			if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+q+" WHERE "+mustQuote(tableTenantColumn(options.Inventory, table.Table))+" = $1::uuid", string(bundle.TenantKey)).Scan(&n); err != nil {
				return nil, classifyPGError(op, err)
			}
			existingRows += n
		}
		if existingRows != 0 && options.Policy == RestoreFailOnExisting {
			return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant rows already exist", false)
		}
		if _, err := tx.Exec(ctx, `UPDATE tenantdb_control.tenant_lifecycle SET state='restoring',record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid`, string(bundle.TenantKey)); err != nil {
			return nil, classifyPGError(op, err)
		}
		if options.Policy == RestoreReplaceAfterQuiescence {
			for _, table := range bundle.Tables {
				q, _ := QuoteQualifiedIdentifier(table.Schema, table.Table)
				if _, err := tx.Exec(ctx, "DELETE FROM "+q+" WHERE "+mustQuote(tableTenantColumn(options.Inventory, table.Table))+" = $1::uuid", string(bundle.TenantKey)); err != nil {
					return nil, classifyPGError(op, err)
				}
			}
		}
	} else {
		if options.TargetTenantID == "" {
			return nil, fmt.Errorf("target tenant ID is required for import-as-new-tenant")
		}
		if err := options.TargetTenantID.Validate(); err != nil {
			return nil, err
		}
		newKey, err := core.NewTenantKey()
		if err != nil {
			return nil, err
		}
		targetKey = newKey
		if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.tenant_identity(tenant_key,tenant_id,isolation) VALUES($1::uuid,$2,'postgres-query')`, string(newKey), string(options.TargetTenantID)); err != nil {
			return nil, classifyPGError(op, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.tenant_lifecycle(tenant_key,state,lifecycle_generation,record_version) VALUES($1::uuid,'restoring',1,1)`, string(newKey)); err != nil {
			return nil, classifyPGError(op, err)
		}
		for _, table := range bundle.Tables {
			stageQ, _ := QuoteQualifiedIdentifier(staging, table.Table)
			col := mustQuote(tableTenantColumn(options.Inventory, table.Table))
			if _, err := tx.Exec(ctx, "UPDATE "+stageQ+" SET "+col+" = $1::uuid", string(newKey)); err != nil {
				return nil, classifyPGError(op, err)
			}
		}
	}
	for _, table := range bundle.Tables {
		sourceQ, _ := QuoteQualifiedIdentifier(staging, table.Table)
		targetQ, _ := QuoteQualifiedIdentifier(table.Schema, table.Table)
		quoted := make([]string, len(table.Columns))
		for i, c := range table.Columns {
			quoted[i] = mustQuote(c)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO "+targetQ+" ("+strings.Join(quoted, ",")+") SELECT "+strings.Join(quoted, ",")+" FROM "+sourceQ); err != nil {
			return nil, classifyPGError(op, err)
		}
		var residual int64
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+targetQ+" WHERE "+mustQuote(tableTenantColumn(options.Inventory, table.Table))+"=$1::uuid", string(targetKey)).Scan(&residual); err != nil {
			return nil, classifyPGError(op, err)
		}
		if residual != table.RowCount {
			return nil, core.NewError(core.ErrorCodeRestoreFailed, op, "post-restore row count validation failed", false)
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE tenantdb_control.tenant_lifecycle SET state='active',record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid`, string(targetKey)); err != nil {
		return nil, classifyPGError(op, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, classifyPGError(op, err)
	}
	committed = true
	return &QueryRestoreResult{SourceTenantKey: bundle.TenantKey, TargetTenantKey: targetKey, RowsRestored: rows, Policy: options.Policy}, nil
}

func tableTenantColumn(inventory core.TenantDataInventory, table string) string {
	for _, t := range inventory.Tables {
		if t.Table == table || strings.TrimPrefix(t.Table, "public.") == table {
			return t.TenantKeyColumn
		}
	}
	return "tenant_id"
}
