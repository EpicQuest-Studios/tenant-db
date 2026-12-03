// Command sqliteartifactexchange produces and consumes encrypted or unencrypted
// tdba1 sqlite-database export artifacts for the bidirectional cross-language
// artifact-exchange check. Catalog seeding in restore mode models the control
// plane handoff that accompanies artifact replication; payload decoding and
// tenant restoration use the real control-plane/transfer implementation.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/controlplane"
	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

const artifactExchangeSchemaSQL = "CREATE TABLE exchange_items(id INTEGER PRIMARY KEY, v TEXT);"
const artifactExchangeRowValue = "cross-language-row"
const logicalParentSchemaSQL = `CREATE TABLE logical_parents(tenant_key TEXT NOT NULL, id INTEGER PRIMARY KEY, note TEXT);`
const logicalChildSchemaSQL = `CREATE TABLE logical_children(tenant_key TEXT NOT NULL, id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES logical_parents(id), nullable TEXT, empty_text TEXT NOT NULL, null_literal TEXT NOT NULL, int64_min INTEGER NOT NULL, int64_max INTEGER NOT NULL, real_value REAL NOT NULL, blob_empty BLOB NOT NULL, blob_value BLOB NOT NULL);`

type artifactExchangeOptions struct {
	mode             string
	root             string
	tenantID         string
	artifactOut      string
	artifact         string
	producerEvidence string
	out              string
	encrypted        bool
	logical          bool
	keyID            string
}

type producerEvidence struct {
	SchemaVersion  int             `json:"schemaVersion"`
	Language       string          `json:"language"`
	Mode           string          `json:"mode"`
	TenantID       string          `json:"tenantId"`
	TenantKey      string          `json:"tenantKey"`
	ArtifactID     string          `json:"artifactId"`
	ArtifactFile   string          `json:"artifactFile"`
	RowValue       string          `json:"rowValue"`
	ManifestSha256 string          `json:"manifestSha256"`
	Manifest       json.RawMessage `json:"manifest"`
	ArtifactRecord json.RawMessage `json:"artifactRecord"`
}

type consumerEvidence struct {
	SchemaVersion    int      `json:"schemaVersion"`
	Language         string   `json:"language"`
	Mode             string   `json:"mode"`
	ProducerLanguage string   `json:"producerLanguage"`
	TenantID         string   `json:"tenantId"`
	TenantKey        string   `json:"tenantKey"`
	DatabaseID       string   `json:"databaseId"`
	ArtifactID       string   `json:"artifactId"`
	Operation        string   `json:"operation"`
	TenantState      string   `json:"tenantState"`
	Rows             []string `json:"rows"`
}

func main() {
	if err := run(os.Args); err != nil {
		fmt.Fprintf(os.Stderr, "sqliteartifactexchange: %v\n", err)
		os.Exit(1)
	}
}

func run(argv []string) error {
	if len(argv) < 2 {
		return errors.New("usage: sqliteartifactexchange produce|restore -root DIR [options]")
	}
	opts, err := parseFlags(argv[1], argv[2:])
	if err != nil {
		return err
	}
	ctx := context.Background()
	switch opts.mode {
	case "produce":
		return produce(ctx, opts)
	case "restore":
		return restore(ctx, opts)
	default:
		return fmt.Errorf("unsupported mode %q", opts.mode)
	}
}

func parseFlags(mode string, args []string) (artifactExchangeOptions, error) {
	fs := flag.NewFlagSet("sqliteartifactexchange "+mode, flag.ContinueOnError)
	opts := artifactExchangeOptions{mode: mode}
	fs.StringVar(&opts.root, "root", "", "standalone storage root")
	fs.StringVar(&opts.tenantID, "tenant-id", "", "tenant id")
	fs.StringVar(&opts.artifactOut, "artifact-out", "", "copy produced artifact envelope to this path")
	fs.StringVar(&opts.artifact, "artifact", "", "producer artifact envelope input path")
	fs.StringVar(&opts.producerEvidence, "producer-evidence", "", "producer evidence JSON input path")
	fs.StringVar(&opts.out, "out", "", "evidence JSON output path; stdout when empty")
	fs.BoolVar(&opts.encrypted, "encrypted", false, "encrypt produced artifact and configure the deterministic exchange key provider")
	fs.BoolVar(&opts.logical, "logical", false, "use QUERY sqlite-logical-export artifacts")
	fs.StringVar(&opts.keyID, "key-id", "artifact-exchange-key", "artifact encryption key id")
	if err := fs.Parse(args); err != nil {
		return opts, err
	}
	if opts.root == "" || opts.tenantID == "" {
		return opts, fmt.Errorf("-root and -tenant-id are required")
	}
	if mode == "produce" && opts.artifactOut == "" {
		return opts, fmt.Errorf("-artifact-out is required in produce mode")
	}
	if mode == "restore" && (opts.artifact == "" || opts.producerEvidence == "") {
		return opts, fmt.Errorf("-artifact and -producer-evidence are required in restore mode")
	}
	return opts, nil
}

func openStandalone(ctx context.Context, root string) (*controlplane.Standalone, error) {
	keyProvider, err := core.NewDeterministicKeyProvider(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		return nil, err
	}
	return controlplane.OpenStandalone(ctx, controlplane.StandaloneConfig{StorageRoot: root, InstanceID: "artifact-exchange", KeyProvider: keyProvider})
}

func copyFile(source, destination string) error {
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	if err := os.MkdirAll(filepath.Dir(destination), 0o700); err != nil {
		return err
	}
	out, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	syncErr := out.Sync()
	closeErr := out.Close()
	if copyErr != nil || syncErr != nil || closeErr != nil {
		_ = os.Remove(destination)
		return firstError(copyErr, syncErr, closeErr)
	}
	return nil
}

func firstError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func logicalExchangeInventory() *core.TenantDataInventory {
	return &core.TenantDataInventory{InventoryVersion: "logical-exchange-v1", Tables: []core.TenantDataInventoryTable{
		{Table: "logical_parents", TenantKeyColumn: "tenant_key", Ownership: core.InventoryOwnershipTenant, IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1, ForeignKeys: []core.JSONObject{}},
		{Table: "logical_children", TenantKeyColumn: "tenant_key", Ownership: core.InventoryOwnershipTenant, IncludeInTenantExport: true, ExportOrder: 2, EraseOrder: 2, ForeignKeys: []core.JSONObject{{"table": "logical_parents", "from": "parent_id", "to": "id"}}},
	}}
}

func seedLogicalQueryExchangeRows(ctx context.Context, standalone *controlplane.Standalone, provisioned *controlplane.QueryProvisionResult) error {
	physicalIndex := uint32(provisioned.PhysicalShard.PhysicalShardIndex)
	firstShard := uint32(provisioned.PhysicalShard.FirstShardId)
	identity := sqlite.IdentityMetadata{
		NamespaceID: "standalone", ShardID: firstShard, DatabaseID: provisioned.PhysicalShard.DatabaseId, PhysicalShardIndex: &physicalIndex,
		Isolation: core.IsolationSQLiteQuery, LifecycleGeneration: 1, MetadataVersion: sqlite.TenantDBMetadataVersion,
		CreatedAtUnixMillis: time.Now().UnixMilli(),
	}
	db, err := sqlite.OpenDatabase(ctx, standalone.Manager, sqlite.AcquireRequest{DatabaseID: provisioned.PhysicalShard.DatabaseId, ShardID: firstShard, Type: sqlite.LeaseOperation, ExpectedIdentity: &identity, OwnerEpoch: 1})
	if err != nil {
		return err
	}
	minInt64 := -int64(9223372036854775807) - 1
	statements := []struct {
		sql  string
		args []any
	}{
		{logicalParentSchemaSQL, nil},
		{logicalChildSchemaSQL, nil},
		{"INSERT INTO logical_parents(tenant_key,id,note) VALUES(?,?,?)", []any{string(provisioned.Tenant.TenantKey), int64(1), "logical-parent"}},
		{"INSERT INTO logical_children(tenant_key,id,parent_id,nullable,empty_text,null_literal,int64_min,int64_max,real_value,blob_empty,blob_value) VALUES(?,?,?,?,?,?,?,?,?,?,?)", []any{string(provisioned.Tenant.TenantKey), int64(1), int64(1), nil, "", "NULL", minInt64, int64(9223372036854775807), float64(1.5), []byte{}, []byte{0, 1, 2, 255}}},
		{"INSERT INTO logical_parents(tenant_key,id,note) VALUES(?,?,?)", []any{"tenant-other", int64(99), "other-tenant"}},
	}
	for _, statement := range statements {
		if _, err := db.Exec(ctx, statement.sql, statement.args...); err != nil {
			_ = db.Close()
			return err
		}
	}
	return db.Close()
}

func produce(ctx context.Context, opts artifactExchangeOptions) error {
	standalone, err := openStandalone(ctx, opts.root)
	if err != nil {
		return err
	}
	tenantKey := core.TenantKey("")
	if opts.logical {
		queryProvisioned, provisionErr := standalone.ProvisionQueryTenant(ctx, controlplane.QueryProvisionRequest{
			TenantID: core.TenantId(opts.tenantID), GroupSize: 2, TargetSchemaVersion: 1, IdempotencyKey: "artifact-exchange-query-provision-" + opts.tenantID,
			ActorRef: "artifact-exchange",
		})
		if provisionErr != nil {
			return errors.Join(provisionErr, standalone.Close(ctx))
		}
		if err := seedLogicalQueryExchangeRows(ctx, standalone, queryProvisioned); err != nil {
			return errors.Join(err, standalone.Close(ctx))
		}
		tenantKey = queryProvisioned.Tenant.TenantKey
	} else {
		provisioned, provisionErr := standalone.ProvisionTenant(ctx, controlplane.ProvisionRequest{
			TenantID: core.TenantId(opts.tenantID), TargetSchemaVersion: 1, DesiredSchemaSQL: artifactExchangeSchemaSQL,
			IdempotencyKey: "artifact-exchange-provision-" + opts.tenantID, ActorRef: "artifact-exchange", Reason: "cross-language tdba1 exchange",
		})
		if provisionErr != nil {
			return errors.Join(provisionErr, standalone.Close(ctx))
		}
		db, openErr := standalone.OpenTenantDatabase(ctx, provisioned.Tenant.TenantKey)
		if openErr != nil {
			return errors.Join(openErr, standalone.Close(ctx))
		}
		_, execErr := db.Exec(ctx, "INSERT INTO exchange_items(id,v) VALUES(?,?)", int64(1), artifactExchangeRowValue)
		closeErr := db.Close()
		if execErr != nil || closeErr != nil {
			return errors.Join(firstError(execErr, closeErr), standalone.Close(ctx))
		}
		tenantKey = provisioned.Tenant.TenantKey
	}
	exportOptions := controlplane.ExportOptions{
		ActorRef: "artifact-exchange", Reason: "cross-language logical/database exchange",
	}
	if opts.logical {
		exportOptions.Compression = core.ArtifactCompressionNone
		exportOptions.Inventory = logicalExchangeInventory()
	}
	if opts.encrypted {
		exportOptions.KeyID = opts.keyID
	}
	exported, err := standalone.ExportTenant(ctx, tenantKey, exportOptions, "artifact-exchange-export-"+opts.tenantID)
	if err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	artifactID := exported.Artifact.ArtifactId
	sourcePath := filepath.Join(opts.root, "artifact-transport", "artifacts", string(artifactID)+".tdba")
	if err := copyFile(sourcePath, opts.artifactOut); err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	manifest, stream, err := standalone.Artifacts.GetArtifact(ctx, exported.Artifact.Locator)
	if err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	_ = stream.Close()
	info, err := os.Stat(sourcePath)
	if err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	whole, err := os.ReadFile(sourcePath)
	if err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	digest := sha256.Sum256(whole)
	manifest.StoredByteLength = info.Size()
	manifest.StoredSha256 = hex.EncodeToString(digest[:])
	manifestJSON, err := core.MarshalCanonical(manifest)
	if err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	recordJSON, err := core.MarshalCanonical(exported.Artifact)
	if err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	evidence := producerEvidence{
		SchemaVersion: 1, Language: "go", Mode: "produce", TenantID: opts.tenantID,
		TenantKey: string(tenantKey), ArtifactID: string(artifactID), ArtifactFile: filepath.Base(opts.artifactOut),
		RowValue: artifactExchangeRowValue, ManifestSha256: exported.Artifact.ManifestSha256,
		Manifest: json.RawMessage(manifestJSON), ArtifactRecord: json.RawMessage(recordJSON),
	}
	closeStandaloneErr := standalone.Close(ctx)
	if closeStandaloneErr != nil {
		return closeStandaloneErr
	}
	return emitEvidence(opts.out, evidence)
}

func restore(ctx context.Context, opts artifactExchangeOptions) error {
	producerData, err := os.ReadFile(opts.producerEvidence)
	if err != nil {
		return err
	}
	var producer producerEvidence
	if err := json.Unmarshal(producerData, &producer); err != nil {
		return err
	}
	var manifest core.TenantArtifactManifest
	if err := core.UnmarshalCanonical(producer.Manifest, &manifest); err != nil {
		return fmt.Errorf("decode producer tdba1 manifest evidence: %w", err)
	}
	expectedKind := core.ArtifactKindSQLiteDatabaseImage
	if opts.logical {
		expectedKind = core.ArtifactKindSQLiteLogicalExport
	}
	if string(manifest.ArtifactId) != producer.ArtifactID || manifest.Envelope != core.ArtifactEnvelopeTDBA1 || manifest.ArtifactKind != expectedKind {
		return fmt.Errorf("producer evidence does not describe the expected sqlite exchange artifact")
	}
	standalone, err := openStandalone(ctx, opts.root)
	if err != nil {
		return err
	}
	objectPath := filepath.Join(opts.root, "artifact-transport", "artifacts", string(manifest.ArtifactId)+".tdba")
	if err := copyFile(opts.artifact, objectPath); err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	locator := core.ArtifactLocator{"transport": "local-fs", "artifactId": string(manifest.ArtifactId), "path": "artifacts/" + string(manifest.ArtifactId) + ".tdba"}
	manifestSha, err := core.ManifestHeaderSha256(manifest)
	if err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	record := core.ArtifactRecord{
		ArtifactId: manifest.ArtifactId, TenantKey: manifest.TenantKey, DatabaseId: manifest.DatabaseId,
		Purpose: manifest.Purpose, State: core.ArtifactStateAvailable, Locator: locator, ManifestSha256: manifestSha,
		RetentionClass: "default", CreatedAt: now, RecordVersion: 1,
	}
	if _, err := standalone.Store.PutArtifactRecord(ctx, record); err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	// Go restore operations are cataloged under the artifact's source tenant
	// key even when export-import creates a new incarnation. A cross-control-plane
	// artifact handoff therefore carries a minimal archived source-tenant catalog
	// record alongside the artifact manifest. It is metadata only: no source data
	// file is opened or required during import.
	if manifest.TenantKey == nil {
		return errors.Join(errors.New("producer manifest lacks source tenantKey"), standalone.Close(ctx))
	}
	if _, err := standalone.Store.GetTenantByKey(ctx, *manifest.TenantKey); err != nil {
		if !core.IsCode(err, core.ErrorCodeTenantNotFound) {
			return errors.Join(err, standalone.Close(ctx))
		}
		sourceTenantID := core.TenantId(producer.TenantID)
		sourceTenant := core.TenantRecord{
			TenantId: &sourceTenantID, TenantKey: *manifest.TenantKey, Isolation: core.IsolationSQLiteDatabase,
			State: core.TenantArchived, DatabaseId: manifest.DatabaseId, ShardId: manifest.ShardId,
			LifecycleGeneration: 1, CreatedAt: now, UpdatedAt: now, RecordVersion: 1,
		}
		if manifest.ArtifactKind == core.ArtifactKindSQLiteLogicalExport {
			physicalIndex := uint32(0)
			sourceTenant.Isolation = core.IsolationSQLiteQuery
			sourceTenant.DatabaseId = nil
			sourceTenant.PhysicalShardIndex = &physicalIndex
		}
		if _, err := standalone.Store.CreateTenant(ctx, sourceTenant, "artifact-source-catalog:"+string(manifest.ArtifactId)); err != nil {
			return errors.Join(err, standalone.Close(ctx))
		}
	}
	restored, err := standalone.RestoreArtifact(ctx, controlplane.RestoreOptions{
		ArtifactID: manifest.ArtifactId, Kind: core.RestoreKindExportImport, TenantID: core.TenantId(opts.tenantID),
		ActorRef: "artifact-exchange", Reason: "cross-language tdba1 import",
	}, "artifact-exchange-import-"+opts.tenantID)
	if err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	if restored.Tenant == nil {
		return errors.Join(errors.New("export-import restore returned no tenant"), standalone.Close(ctx))
	}
	db, err := standalone.OpenTenantDatabase(ctx, restored.Tenant.TenantKey)
	if err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	rows := make([]string, 0, 1)
	var queryErr error
	if manifest.ArtifactKind == core.ArtifactKindSQLiteLogicalExport {
		queryErr = db.Query(ctx, "SELECT printf('%s|%s|%s|%d|%d|%g|%d|%d', coalesce(nullable,'<null>'), empty_text, null_literal, int64_min, int64_max, real_value, length(blob_empty), length(blob_value)) FROM logical_children ORDER BY id", nil, func(result *sqlite.Rows) error {
			for result.Next() {
				var value string
				if err := result.Scan(&value); err != nil {
					return err
				}
				rows = append(rows, value)
			}
			return nil
		})
	} else {
		queryErr = db.Query(ctx, "SELECT v FROM exchange_items ORDER BY id", nil, func(result *sqlite.Rows) error {
			for result.Next() {
				var value string
				if err := result.Scan(&value); err != nil {
					return err
				}
				rows = append(rows, value)
			}
			return nil
		})
	}
	closeErr := db.Close()
	if queryErr != nil || closeErr != nil {
		return errors.Join(firstError(queryErr, closeErr), standalone.Close(ctx))
	}
	evidence := consumerEvidence{
		SchemaVersion: 1, Language: "go", Mode: "restore", ProducerLanguage: producer.Language,
		TenantID: opts.tenantID, TenantKey: string(restored.Tenant.TenantKey), DatabaseID: string(restored.Database),
		ArtifactID: string(manifest.ArtifactId), Operation: string(restored.Operation.State), TenantState: string(restored.Tenant.State), Rows: rows,
	}
	closeStandaloneErr := standalone.Close(ctx)
	if closeStandaloneErr != nil {
		return closeStandaloneErr
	}
	return emitEvidence(opts.out, evidence)
}

func emitEvidence(path string, evidence any) error {
	encoded, err := json.MarshalIndent(evidence, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if path == "" {
		_, err = os.Stdout.Write(encoded)
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return os.WriteFile(path, encoded, 0o600)
}
