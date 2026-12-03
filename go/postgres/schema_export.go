package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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
	work, err := os.MkdirTemp(options.TempDir, "tenantdb-pg-schema-export-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	dumpPath := filepath.Join(work, "schema.dump")
	env, err := pgCommandEnvironment(cp.cluster.config.ControlURL)
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, options.PgDumpPath, "--format=custom", "--schema="+options.SchemaName, "--file="+dumpPath, "--dbname="+cp.cluster.config.ControlURL)
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, core.NewError(core.ErrorCodeBackupFailed, op, "pg_dump schema export failed", false)
	}
	deps := []string{}
	rows, err := cp.cluster.control.pool.Query(ctx, `SELECT DISTINCT 'extension:'||e.extname FROM pg_extension e WHERE e.extname <> 'plpgsql' UNION ALL SELECT 'type:'||n.nspname||'.'||t.typname FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname='public' ORDER BY 1`)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var s string
			if rows.Scan(&s) == nil {
				deps = append(deps, s)
			}
		}
	}
	depBytes, _ := json.Marshal(map[string]any{"schema": options.SchemaName, "dependencies": deps, "pgDumpVersion": "18", "generatedAt": time.Now().UTC().Truncate(time.Millisecond)})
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
	tarFile, err := os.Create(tarPath)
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

var schemaTokenPattern = regexp.MustCompile(`\bt_[0-9a-f]{32}\b`)

// RestoreSchemaDumpToStaging converts the immutable custom-format dump to SQL
// with pg_restore, rewrites only the validated schema identifier token to a new
// staging schema, applies it under a controlled path, and validates object presence.
func (cp *ControlPlane) RestoreSchemaDumpToStaging(ctx context.Context, src io.Reader, stagingSchema string) ([]string, error) {
	op := "postgres.restore.schema"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if err := ValidateSchemaName(stagingSchema); err != nil {
		return nil, err
	}
	work, err := os.MkdirTemp("", "tenantdb-pg-schema-restore-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	tarPath := filepath.Join(work, "payload.tar")
	out, err := os.Create(tarPath)
	if err != nil {
		return nil, err
	}
	_, readErr := core.ReadEnvelope(ctx, src, out, core.EnvelopeReadOptions{})
	closeErr := out.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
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
	var original string
	if m := schemaTokenPattern.FindString(text); m != "" {
		original = m
	} else {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "schema dump does not contain a tenant schema token", false)
	}
	text = strings.ReplaceAll(text, original, stagingSchema)
	u, err := url.Parse(cp.cluster.config.ControlURL)
	if err != nil {
		return nil, err
	}
	env := os.Environ()
	if password, ok := u.User.Password(); ok {
		env = append(env, "PGPASSWORD="+password)
	}
	args := []string{"-X", "-q", "-v", "ON_ERROR_STOP=1", "-h", u.Hostname(), "-p", u.Port(), "-U", u.User.Username(), "-d", strings.TrimPrefix(u.Path, "/")}
	cmd = exec.CommandContext(ctx, "psql", args...)
	cmd.Env = env
	cmd.Stdin = strings.NewReader("SET search_path = pg_catalog, " + mustQuote(stagingSchema) + ";\n" + text)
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
		if rows.Scan(&s) == nil {
			objects = append(objects, s)
		}
	}
	return objects, rows.Err()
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
