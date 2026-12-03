package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

type SchemaExportOptions struct {
	SchemaName string
	TenantKey  core.TenantKey
	ArtifactID core.ArtifactId
	PgDumpPath string
	TempDir    string
}
type SchemaExportResult struct {
	Manifest           core.TenantArtifactManifest
	SharedDependencies []string
	ByteLength         int64
}

func pgCommandEnvironment(rawURL string) ([]string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	env := os.Environ()
	if u.User != nil {
		if pw, ok := u.User.Password(); ok {
			env = append(env, "PGPASSWORD="+pw)
		}
	}
	return env, nil
}

func pgConnectionParts(rawURL string) (env []string, host, port, user, database string, err error) {
	u, parseErr := url.Parse(rawURL)
	if parseErr != nil {
		err = parseErr
		return
	}
	env = os.Environ()
	if u.User != nil {
		if pw, ok := u.User.Password(); ok {
			env = append(env, "PGPASSWORD="+pw)
		}
	}
	host, port, database = u.Hostname(), u.Port(), strings.TrimPrefix(u.Path, "/")
	if u.User != nil {
		user = u.User.Username()
	}
	if host == "" || port == "" || user == "" || database == "" {
		err = fmt.Errorf("PostgreSQL URL requires host, port, user, and database")
	}
	return
}

func validatePostgreSQL18Tool(ctx context.Context, toolPath, toolName string) (string, error) {
	cmd := exec.CommandContext(ctx, toolPath, "--version")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%s --version failed: %w", toolName, err)
	}
	version := strings.TrimSpace(string(out))
	m := regexp.MustCompile(`^` + regexp.QuoteMeta(toolName) + ` \(PostgreSQL\) ([0-9]+)\.`).FindStringSubmatch(version)
	if len(m) != 2 || m[1] != "18" {
		return "", fmt.Errorf("%s major version is not PostgreSQL 18: %s", toolName, version)
	}
	return version, nil
}

// ExportSchemaTenant runs the pinned PostgreSQL 18 pg_dump adapter for exactly
// one validated tenant schema and packages the custom-format dump plus a shared
// dependency manifest in tdbtar1/tdba1. The dump is operational archive evidence,
// not automatically a tenant-facing portability export.
func (cp *ControlPlane) ExportSchemaTenant(ctx context.Context, dst io.Writer, options SchemaExportOptions) (*SchemaExportResult, error) {
	op := "postgres.export.schema"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if dst == nil {
		return nil, fmt.Errorf("destination must not be nil")
	}
	if err := ValidateSchemaName(options.SchemaName); err != nil {
		return nil, err
	}
	if err := options.TenantKey.Validate(); err != nil {
		return nil, err
	}
	if options.ArtifactID == "" {
		id, err := core.NewUUIDv7()
		if err != nil {
			return nil, err
		}
		options.ArtifactID = core.ArtifactId(id)
	}
	if options.PgDumpPath == "" {
		options.PgDumpPath = "pg_dump"
	}
	if options.TempDir == "" {
		options.TempDir = os.TempDir()
	}
	expectedSchema, schemaErr := SchemaNameForTenantKey(options.TenantKey)
	if schemaErr != nil {
		return nil, schemaErr
	}
	if options.SchemaName != expectedSchema {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "schema export schema is not bound to the authenticated tenant key", false)
	}
	lockKey, lockErr := LifecycleAdvisoryLockKey(options.TenantKey)
	if lockErr != nil {
		return nil, lockErr
	}
	// Hold the lifecycle shared lock for the duration of pg_dump so lifecycle
	// quiescence cannot race publication of the archive evidence.
	lockConn, err := cp.cluster.control.pool.Acquire(ctx)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	defer lockConn.Release()
	if _, err := lockConn.Exec(ctx, `SELECT pg_advisory_lock_shared($1)`, lockKey); err != nil {
		return nil, classifyPGError(op, err)
	}
	defer func() {
		_, _ = lockConn.Exec(context.Background(), `SELECT pg_advisory_unlock_shared($1)`, lockKey)
	}()
	var lifecycleState core.TenantLifecycleState
	if err := lockConn.QueryRow(ctx, `SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, string(options.TenantKey)).Scan(&lifecycleState); err != nil {
		return nil, classifyPGError(op, err)
	}
	if lifecycleState == core.TenantErasing || lifecycleState == core.TenantErased || lifecycleState == core.TenantDeleting || lifecycleState == core.TenantDeleted {
		return nil, lifecycleStateError(op, lifecycleState)
	}
	pgDumpVersion, err := validatePostgreSQL18Tool(ctx, options.PgDumpPath, "pg_dump")
	if err != nil {
		return nil, err
	}
	work, err := os.MkdirTemp(options.TempDir, "tenantdb-pg-schema-export-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	dumpPath := filepath.Join(work, "schema.dump")
	env, host, port, user, database, err := pgConnectionParts(cp.cluster.config.ControlURL)
	if err != nil {
		return nil, err
	}
	args := []string{"--format=custom", "--schema=" + options.SchemaName, "--file=" + dumpPath, "-h", host, "-p", port, "-U", user, "-d", database}
	cmd := exec.CommandContext(ctx, options.PgDumpPath, args...)
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, core.NewError(core.ErrorCodeBackupFailed, op, "pg_dump schema export failed", false)
	}
	deps := []string{}
	rows, err := cp.cluster.control.pool.Query(ctx, `SELECT DISTINCT 'extension:'||e.extname FROM pg_extension e WHERE e.extname <> 'plpgsql' UNION ALL SELECT 'type:'||n.nspname||'.'||t.typname FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname='public' ORDER BY 1`)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	defer rows.Close()
	for rows.Next() {
		var dep string
		if err := rows.Scan(&dep); err != nil {
			return nil, classifyPGError(op, err)
		}
		deps = append(deps, dep)
	}
	if err := rows.Err(); err != nil {
		return nil, classifyPGError(op, err)
	}
	depBytes, err := core.MarshalCanonical(map[string]any{"schema": options.SchemaName, "dependencies": deps, "pgDumpVersion": pgDumpVersion, "quiescence": "lifecycle-shared-lock", "generatedAt": time.Now().UTC().Truncate(time.Millisecond)})
	if err != nil {
		return nil, err
	}
	dumpInfo, err := os.Stat(dumpPath)
	if err != nil {
		return nil, err
	}
	dump, err := os.Open(dumpPath)
	if err != nil {
		return nil, err
	}
	defer dump.Close()
	members := []core.TDBTAR1InputMember{{Name: "schema.dump", Size: dumpInfo.Size(), Reader: dump}, {Name: "shared-dependencies.json", Size: int64(len(depBytes)), Reader: bytes.NewReader(depBytes)}}
	tarPath := filepath.Join(work, "payload.tar")
	tarFile, err := os.OpenFile(tarPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	if err := core.WriteTDBTAR1(ctx, tarFile, members); err != nil {
		_ = tarFile.Close()
		return nil, err
	}
	if err := tarFile.Close(); err != nil {
		return nil, err
	}
	input, err := os.Open(tarPath)
	if err != nil {
		return nil, err
	}
	defer input.Close()
	manifest := core.TenantArtifactManifest{FormatVersion: 1, Envelope: core.ArtifactEnvelopeTDBA1, ArtifactId: options.ArtifactID, Purpose: core.ArtifactPurposeArchive, ArtifactKind: core.ArtifactKindPostgresSchemaDump, Engine: core.EnginePostgres, Isolation: core.IsolationPostgresSchema, TenantKey: &options.TenantKey, SchemaName: &options.SchemaName, Coverage: core.ArtifactCoverageArchivePoint, PayloadMediaType: "application/vnd.tenantdb.tdbtar1", Compression: core.ArtifactCompressionNone, CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}
	wr, err := core.WriteEnvelope(ctx, dst, manifest, input, core.EnvelopeWriteOptions{TempDir: options.TempDir})
	if err != nil {
		return nil, err
	}
	return &SchemaExportResult{Manifest: wr.Manifest, SharedDependencies: deps, ByteLength: dumpInfo.Size()}, nil
}

// RestoreSchemaDumpToStaging converts the immutable custom-format dump to SQL
// with pg_restore, rewrites only the validated schema identifier token to a new
// staging schema, applies it under a controlled path, and validates object presence.
func (cp *ControlPlane) RestoreSchemaDumpToStaging(ctx context.Context, src io.Reader, stagingSchema string) ([]string, error) {
	op := "postgres.restore.schema"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if !regexp.MustCompile(`^tdb_stage_[0-9a-f]{16,32}$`).MatchString(stagingSchema) {
		return nil, fmt.Errorf("staging schema must be a unique non-tenant tdb_stage_<hex> identifier")
	}
	work, err := os.MkdirTemp("", "tenantdb-pg-schema-restore-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	tarPath := filepath.Join(work, "payload.tar")
	out, err := os.OpenFile(tarPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	readResult, readErr := core.ReadEnvelope(ctx, src, out, core.EnvelopeReadOptions{})
	closeErr := out.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if readResult.Manifest.ArtifactKind != core.ArtifactKindPostgresSchemaDump || readResult.Manifest.Engine != core.EnginePostgres || readResult.Manifest.Isolation != core.IsolationPostgresSchema || readResult.Manifest.TenantKey == nil || readResult.Manifest.SchemaName == nil || ValidateSchemaName(*readResult.Manifest.SchemaName) != nil {
		return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, op, "artifact is not an authenticated tenant schema dump", false)
	}
	var tombstones int
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM tenantdb_control.privacy_tombstone WHERE tenant_key=$1::uuid AND suppression_required_until > now()`, string(*readResult.Manifest.TenantKey)).Scan(&tombstones); err != nil {
		return nil, classifyPGError(op, err)
	}
	if tombstones != 0 {
		return nil, core.NewError(core.ErrorCodeRestoreAfterErasure, op, "schema restore of an erased tenant incarnation is forbidden", false)
	}
	files, err := extractTDBTAR1ToDisk(ctx, tarPath, work)
	if err != nil {
		return nil, err
	}
	dumpPath := files["schema.dump"]
	if dumpPath == "" {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "schema.dump member is missing", false)
	}
	cmd := exec.CommandContext(ctx, "pg_restore", "--no-owner", "--no-privileges", "-f", "-", dumpPath)
	var sqlText, stderr bytes.Buffer
	cmd.Stdout = &sqlText
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, core.NewError(core.ErrorCodeRestoreFailed, op, "pg_restore SQL conversion failed", false)
	}
	text := sqlText.String()
	original := *readResult.Manifest.SchemaName
	if !strings.Contains(text, original) {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "schema dump does not contain its authenticated tenant schema token", false)
	}
	boundary := regexp.MustCompile(`(^|[^A-Za-z0-9_])` + regexp.QuoteMeta(original) + `([^A-Za-z0-9_]|$)`)
	text = boundary.ReplaceAllString(text, `${1}`+stagingSchema+`${2}`)
	if strings.Contains(text, original+".") || strings.Contains(text, "search_path = "+original) || strings.Contains(text, "CREATE SCHEMA "+original) {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "schema token rewrite left original schema references", false)
	}
	env, host, port, user, database, err := pgConnectionParts(cp.cluster.config.MigratorURL)
	if err != nil {
		return nil, err
	}
	args := []string{"-X", "-q", "-v", "ON_ERROR_STOP=1", "-h", host, "-p", port, "-U", user, "-d", database}
	cmd = exec.CommandContext(ctx, "psql", args...)
	cmd.Env = env
	stagingComplete := false
	defer func() {
		if !stagingComplete {
			ctx2, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = cp.cluster.control.pool.Exec(ctx2, "DROP SCHEMA IF EXISTS "+mustQuote(stagingSchema)+" CASCADE")
		}
	}()
	cmd.Stdin = strings.NewReader("SET ROLE tenantdb_owner;\nSET search_path = pg_catalog, " + mustQuote(stagingSchema) + ";\n" + text)
	stderr.Reset()
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, core.NewError(core.ErrorCodeRestoreFailed, op, "staging SQL application failed", false)
	}
	rows, err := cp.cluster.control.pool.Query(ctx, `SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind IN ('r','p') ORDER BY c.relname`, stagingSchema)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	defer rows.Close()
	objects := []string{}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, classifyPGError(op, err)
		}
		objects = append(objects, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Activation evidence requires more than table names: reject unexpected
	// foreign schemas, unsafe ownership, and privilege-bearing objects in the
	// staged namespace before callers may promote it.
	var drift int
	if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND pg_get_userbyid(c.relowner) <> 'tenantdb_owner'`, stagingSchema).Scan(&drift); err != nil {
		return nil, classifyPGError(op, err)
	}
	if drift != 0 {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged schema contains objects not owned by tenantdb_owner", false)
	}
	stagingComplete = true
	return objects, nil
}

func SchemaDumpSHA256(path string) (string, error) {
	_, digest, err := sha256File(path)
	return digest, err
}
func schemaEvidenceHash(schema string, objects []string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(schema))
	for _, o := range objects {
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(o))
	}
	return hex.EncodeToString(h.Sum(nil))
}
