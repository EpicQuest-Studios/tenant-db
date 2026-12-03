package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
)

type copyBundleTable struct {
	Schema          string   `json:"schema"`
	Table           string   `json:"table"`
	Member          string   `json:"member"`
	Columns         []string `json:"columns"`
	TenantKeyColumn string   `json:"tenantKeyColumn"`
	RowCount        int64    `json:"rowCount"`
	ByteLength      int64    `json:"byteLength"`
	Sha256          string   `json:"sha256"`
}

type copyBundleExclusion struct {
	Table  string `json:"table"`
	Reason string `json:"reason"`
}

type copyBundleManifest struct {
	Format               string
	ArtifactID           core.ArtifactId
	TenantKey            core.TenantKey          `json:"tenantKey"`
	InventoryVersion     string                  `json:"inventoryVersion"`
	SchemaUnitID         core.SchemaUnitId       `json:"schemaUnitId,omitempty"`
	AppliedSchemaVersion *int64                  `json:"appliedSchemaVersion,omitempty"`
	SchemaFingerprint    *core.SchemaFingerprint `json:"schemaFingerprint,omitempty"`
	SnapshotID           string                  `json:"snapshotId"`
	CreatedAt            time.Time               `json:"createdAt"`
	Tables               []copyBundleTable       `json:"tables"`
	Exclusions           []copyBundleExclusion   `json:"exclusions,omitempty"`
}

type copyBundleCSVProfile struct {
	Format string `json:"format"`
	Header bool   `json:"header"`
	Null   string `json:"null"`
	Quote  string `json:"quote"`
}

type copyBundleWireTable struct {
	Schema          string      `json:"schema"`
	Table           string      `json:"table"`
	Member          string      `json:"member"`
	Columns         []string    `json:"columns"`
	TenantKeyColumn string      `json:"tenantKeyColumn"`
	RowCount        json.Number `json:"rowCount"`
	ByteLength      json.Number `json:"byteLength"`
	Sha256          string      `json:"sha256"`
}

type copyBundleWireManifest struct {
	Format               string                  `json:"format"`
	FormatVersion        int                     `json:"formatVersion"`
	ArtifactID           core.ArtifactId         `json:"artifactId,omitempty"`
	ArtifactKind         core.ArtifactKind       `json:"artifactKind"`
	TenantKey            core.TenantKey          `json:"tenantKey"`
	Isolation            core.IsolationMode      `json:"isolation"`
	InventoryVersion     string                  `json:"inventoryVersion"`
	SchemaUnitID         core.SchemaUnitId       `json:"schemaUnitId,omitempty"`
	AppliedSchemaVersion json.Number             `json:"appliedSchemaVersion,omitempty"`
	SchemaFingerprint    *core.SchemaFingerprint `json:"schemaFingerprint,omitempty"`
	SnapshotID           string                  `json:"snapshotId"`
	CreatedAt            time.Time               `json:"createdAt"`
	CSV                  copyBundleCSVProfile    `json:"csv"`
	Tables               []copyBundleWireTable   `json:"tables"`
	Exclusions           []copyBundleExclusion   `json:"exclusions,omitempty"`
}

func manifestJSONNumber(value int64) json.Number { return json.Number(fmt.Sprintf("%d", value)) }

func canonicalCopyBundleManifestBytes(bundle copyBundleManifest) ([]byte, error) {
	wire := copyBundleWireManifest{
		Format: "postgres-copy-bundle/v1", FormatVersion: 1, ArtifactID: bundle.ArtifactID, ArtifactKind: core.ArtifactKindPostgresCopyBundle,
		TenantKey: bundle.TenantKey, Isolation: core.IsolationPostgresQuery, InventoryVersion: bundle.InventoryVersion,
		SchemaUnitID: bundle.SchemaUnitID, SchemaFingerprint: bundle.SchemaFingerprint, SnapshotID: bundle.SnapshotID,
		CreatedAt:  bundle.CreatedAt.UTC().Truncate(time.Millisecond),
		CSV:        copyBundleCSVProfile{Format: "postgres-copy-csv", Header: true, Null: `\N`, Quote: "all"},
		Exclusions: bundle.Exclusions,
	}
	if bundle.AppliedSchemaVersion != nil {
		wire.AppliedSchemaVersion = manifestJSONNumber(*bundle.AppliedSchemaVersion)
	}
	for _, table := range bundle.Tables {
		wire.Tables = append(wire.Tables, copyBundleWireTable{
			Schema: table.Schema, Table: table.Table, Member: table.Member, Columns: table.Columns,
			TenantKeyColumn: table.TenantKeyColumn, RowCount: manifestJSONNumber(table.RowCount),
			ByteLength: manifestJSONNumber(table.ByteLength), Sha256: table.Sha256,
		})
	}
	return core.MarshalCanonical(wire)
}

func decodeCopyBundleManifest(data []byte) (copyBundleManifest, error) {
	var wire copyBundleWireManifest
	if err := core.UnmarshalCanonical(data, &wire); err != nil {
		return copyBundleManifest{}, err
	}
	if wire.Format != "postgres-copy-bundle/v1" || wire.FormatVersion != 1 || wire.ArtifactKind != core.ArtifactKindPostgresCopyBundle || wire.Isolation != core.IsolationPostgresQuery {
		return copyBundleManifest{}, fmt.Errorf("unsupported copy bundle manifest")
	}
	if wire.CSV.Format != "postgres-copy-csv" || !wire.CSV.Header || wire.CSV.Null != `\N` || wire.CSV.Quote != "all" {
		return copyBundleManifest{}, fmt.Errorf("unsupported copy bundle CSV profile")
	}
	out := copyBundleManifest{
		Format: wire.Format, ArtifactID: wire.ArtifactID, TenantKey: wire.TenantKey, InventoryVersion: wire.InventoryVersion,
		SchemaUnitID: wire.SchemaUnitID, SchemaFingerprint: wire.SchemaFingerprint, SnapshotID: wire.SnapshotID,
		CreatedAt: wire.CreatedAt, Exclusions: wire.Exclusions,
	}
	if wire.AppliedSchemaVersion != "" {
		v, err := wire.AppliedSchemaVersion.Int64()
		if err != nil {
			return copyBundleManifest{}, err
		}
		out.AppliedSchemaVersion = &v
	}
	for _, table := range wire.Tables {
		rows, err := table.RowCount.Int64()
		if err != nil || rows < 0 {
			return copyBundleManifest{}, fmt.Errorf("copy bundle rowCount is invalid")
		}
		length, err := table.ByteLength.Int64()
		if err != nil || length < 0 {
			return copyBundleManifest{}, fmt.Errorf("copy bundle byteLength is invalid")
		}
		out.Tables = append(out.Tables, copyBundleTable{
			Schema: table.Schema, Table: table.Table, Member: table.Member, Columns: table.Columns,
			TenantKeyColumn: table.TenantKeyColumn, RowCount: rows, ByteLength: length, Sha256: table.Sha256,
		})
	}
	return out, nil
}

type QueryExportOptions struct {
	Inventory            core.TenantDataInventory
	ArtifactID           core.ArtifactId
	SchemaUnitID         core.SchemaUnitId
	AppliedSchemaVersion *int64
	SchemaFingerprint    *core.SchemaFingerprint
	Compression          core.ArtifactCompression
	KeyProvider          core.KeyProvider
	KeyID                string
	TempDir              string
}

type QueryExportResult struct {
	Manifest   core.TenantArtifactManifest
	Bundle     copyBundleManifest
	RowCount   int64
	ByteLength int64
}

type countingHashWriter struct {
	w io.Writer
	h io.Writer
	n int64
}

func (w *countingHashWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	if n > 0 {
		_, _ = w.h.Write(p[:n])
		w.n += int64(n)
	}
	return n, err
}

func exportInventoryTables(inventory core.TenantDataInventory) ([]core.TenantDataInventoryTable, []copyBundleExclusion, error) {
	if err := inventory.Validate(); err != nil {
		return nil, nil, err
	}
	tables := []core.TenantDataInventoryTable{}
	exclusions := []copyBundleExclusion{}
	for _, table := range inventory.Tables {
		if err := table.Validate(); err != nil {
			return nil, nil, err
		}
		if table.Ownership != core.InventoryOwnershipTenant {
			reason := "non-tenant inventory table excluded"
			if table.IncludeInTenantExport {
				return nil, nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, "postgres.export.query", "refusing to export an unfiltered shared/internal table", false)
			}
			exclusions = append(exclusions, copyBundleExclusion{Table: table.Table, Reason: reason})
			continue
		}
		if table.IncludeInTenantExport {
			tables = append(tables, table)
		} else {
			reason := "excluded by tenant data inventory"
			if table.ExclusionReason != nil && *table.ExclusionReason != "" {
				reason = *table.ExclusionReason
			}
			exclusions = append(exclusions, copyBundleExclusion{Table: table.Table, Reason: reason})
		}
	}
	if len(tables) == 0 {
		return nil, nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, "postgres.export.query", "tenant data inventory contains no exportable tenant-owned tables", false)
	}
	sort.Slice(tables, func(i, j int) bool {
		if tables[i].ExportOrder != tables[j].ExportOrder {
			return tables[i].ExportOrder < tables[j].ExportOrder
		}
		return tables[i].Table < tables[j].Table
	})
	return tables, exclusions, nil
}

func postgresTableColumns(ctx context.Context, tx pgx.Tx, schema, table string) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT a.attname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid
		WHERE n.nspname=$1 AND c.relname=$2 AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`, schema, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("inventory table does not exist or has no columns")
	}
	return out, rows.Err()
}
func postgresPrimaryKeyColumns(ctx context.Context, tx pgx.Tx, schema, table string) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT a.attname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary
		JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum,ord) ON true JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=k.attnum
		WHERE n.nspname=$1 AND c.relname=$2 ORDER BY k.ord`, schema, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// ExportQueryTenant produces the canonical postgres-copy-bundle: a deterministic
// tdbtar1 manifest plus one CSV member per inventory table, packaged in tdba1.
// The source is one REPEATABLE READ READ ONLY snapshot and never scans unfiltered shared tables.
func (cp *ControlPlane) ExportQueryTenant(ctx context.Context, key core.TenantKey, dst io.Writer, options QueryExportOptions) (*QueryExportResult, error) {
	op := "postgres.export.query"
	if err := cp.cluster.validateOpen(op); err != nil {
		return nil, err
	}
	if dst == nil {
		return nil, fmt.Errorf("export destination must not be nil")
	}
	if err := key.Validate(); err != nil {
		return nil, err
	}
	tables, exclusions, err := exportInventoryTables(options.Inventory)
	if err != nil {
		return nil, err
	}
	if options.ArtifactID == "" {
		id, err := core.NewUUIDv7()
		if err != nil {
			return nil, err
		}
		options.ArtifactID = core.ArtifactId(id)
	}
	if options.Compression == "" {
		options.Compression = core.ArtifactCompressionNone
	}
	tempRoot := options.TempDir
	if tempRoot == "" {
		tempRoot = os.TempDir()
	}
	work, err := os.MkdirTemp(tempRoot, "tenantdb-pg-export-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	conn, err := cp.cluster.control.pool.Acquire(ctx)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	defer conn.Release()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	var snapshot string
	if err := tx.QueryRow(ctx, "SELECT pg_current_snapshot()::text").Scan(&snapshot); err != nil {
		return nil, classifyPGError(op, err)
	}
	bundle := copyBundleManifest{Format: "postgres-copy-bundle/v1", ArtifactID: options.ArtifactID, TenantKey: key, InventoryVersion: options.Inventory.InventoryVersion, SchemaUnitID: options.SchemaUnitID, AppliedSchemaVersion: options.AppliedSchemaVersion, SchemaFingerprint: options.SchemaFingerprint, SnapshotID: snapshot, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), Exclusions: exclusions}
	var totalRows, totalBytes int64
	for _, inv := range tables {
		schema, table, err := splitInventoryTable("public", inv.Table)
		if err != nil {
			return nil, err
		}
		cols, err := postgresTableColumns(ctx, tx, schema, table)
		if err != nil {
			return nil, classifyPGError(op, err)
		}
		tenantIndex := -1
		quotedCols := make([]string, len(cols))
		for i, col := range cols {
			if col == inv.TenantKeyColumn {
				tenantIndex = i
			}
			q, err := QuoteIdentifier(col)
			if err != nil {
				return nil, err
			}
			quotedCols[i] = q
		}
		if tenantIndex < 0 {
			return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "inventory tenant key column is absent", false)
		}
		pk, err := postgresPrimaryKeyColumns(ctx, tx, schema, table)
		if err != nil {
			return nil, classifyPGError(op, err)
		}
		order := make([]string, 0, len(cols))
		seenOrder := map[string]bool{}
		appendOrder := func(col string) {
			if col != "" && !seenOrder[col] {
				seenOrder[col] = true
				order = append(order, col)
			}
		}
		// The primary key (tenant key first when needed) gives a short stable
		// prefix; every remaining physical column is a deterministic tie-breaker.
		// Exact duplicate rows are byte-identical, so their relative order cannot
		// affect the exported bytes.
		appendOrder(inv.TenantKeyColumn)
		for _, col := range pk {
			appendOrder(col)
		}
		for _, col := range cols {
			appendOrder(col)
		}
		quotedOrder := make([]string, 0, len(order))
		for _, col := range order {
			q, err := QuoteIdentifier(col)
			if err != nil {
				return nil, err
			}
			quotedOrder = append(quotedOrder, q)
		}
		qualified, err := QuoteQualifiedIdentifier(schema, table)
		if err != nil {
			return nil, err
		}
		member := fmt.Sprintf("tables/%06d.csv", len(bundle.Tables)+1)
		path := filepath.Join(work, member[len("tables/"):])
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, err
		}
		hash := sha256.New()
		counter := &countingHashWriter{w: file, h: hash}
		copySQL := "COPY (SELECT " + strings.Join(quotedCols, ",") + " FROM " + qualified + " WHERE " + mustQuote(inventoryKeyColumn(inv)) + " = '" + string(key) + "'::uuid ORDER BY " + strings.Join(quotedOrder, ",") + ") TO STDOUT WITH (FORMAT csv, HEADER true, NULL '\\N', FORCE_QUOTE *)"
		tag, err := conn.Conn().PgConn().CopyTo(ctx, counter, copySQL)
		closeErr := file.Close()
		if err != nil {
			return nil, classifyPGError(op, err)
		}
		if closeErr != nil {
			return nil, closeErr
		}
		entry := copyBundleTable{Schema: schema, Table: table, Member: member, Columns: cols, TenantKeyColumn: inv.TenantKeyColumn, RowCount: tag.RowsAffected(), ByteLength: counter.n, Sha256: hex.EncodeToString(hash.Sum(nil))}
		bundle.Tables = append(bundle.Tables, entry)
		totalRows += entry.RowCount
		totalBytes += entry.ByteLength
	}
	manifestBytes, err := canonicalCopyBundleManifestBytes(bundle)
	if err != nil {
		return nil, err
	}
	manifestPath := filepath.Join(work, "manifest.json")
	if err := os.WriteFile(manifestPath, manifestBytes, 0o600); err != nil {
		return nil, err
	}
	members := []core.TDBTAR1InputMember{{Name: "manifest.json", Size: int64(len(manifestBytes)), Reader: bytes.NewReader(manifestBytes)}}
	for _, table := range bundle.Tables {
		path := filepath.Join(work, table.Member[7:])
		st, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		members = append(members, core.TDBTAR1InputMember{Name: table.Member, Size: st.Size(), Reader: f})
	}
	tarPath := filepath.Join(work, "bundle.tar")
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
	validateFile, err := os.Open(tarPath)
	if err != nil {
		return nil, err
	}
	_, validateErr := core.ValidateTDBTAR1(validateFile)
	validateCloseErr := validateFile.Close()
	if validateErr != nil {
		return nil, validateErr
	}
	if validateCloseErr != nil {
		return nil, validateCloseErr
	}
	input, err := os.Open(tarPath)
	if err != nil {
		return nil, err
	}
	defer input.Close()
	artifactManifest := core.TenantArtifactManifest{FormatVersion: 1, Envelope: core.ArtifactEnvelopeTDBA1, ArtifactId: options.ArtifactID, Purpose: core.ArtifactPurposeExport, ArtifactKind: core.ArtifactKindPostgresCopyBundle, Engine: core.EnginePostgres, Isolation: core.IsolationPostgresQuery, TenantKey: &key, Coverage: core.ArtifactCoverageExportSnapshot, PayloadMediaType: "application/vnd.tenantdb.tdbtar1", Compression: options.Compression, CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}
	if options.SchemaUnitID != "" {
		unit := options.SchemaUnitID
		artifactManifest.SchemaUnitId = &unit
		artifactManifest.AppliedSchemaVersion = options.AppliedSchemaVersion
		artifactManifest.SchemaFingerprint = options.SchemaFingerprint
	}
	writeResult, err := core.WriteEnvelope(ctx, dst, artifactManifest, input, core.EnvelopeWriteOptions{KeyProvider: options.KeyProvider, KeyID: options.KeyID, TempDir: tempRoot})
	if err != nil {
		return nil, err
	}
	return &QueryExportResult{Manifest: writeResult.Manifest, Bundle: bundle, RowCount: totalRows, ByteLength: totalBytes}, nil
}

func inventoryKeyColumn(inv core.TenantDataInventoryTable) string { return inv.TenantKeyColumn }
func mustQuote(identifier string) string {
	q, err := QuoteIdentifier(identifier)
	if err != nil {
		panic(err)
	}
	return q
}
