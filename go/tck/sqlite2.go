package tck

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/controlplane"
	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

const sqlite2SchemaSQL = "CREATE TABLE items(id INTEGER PRIMARY KEY, tenant_key TEXT, v TEXT);"

func sqlite2Inventory() *core.TenantDataInventory {
	return &core.TenantDataInventory{
		InventoryVersion: "sqlite2-inventory-v1",
		Tables: []core.TenantDataInventoryTable{{
			Table: "items", TenantKeyColumn: "tenant_key", Ownership: core.InventoryOwnershipTenant,
			IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1, ForeignKeys: []core.JSONObject{},
		}},
	}
}

type sqlite2Context struct {
	standalone  *controlplane.Standalone
	tenantID    core.TenantId
	storageRoot string
	artifacts   map[string]core.ArtifactRecord
	audit       *core.MemoryAuditSink
}

func sqlite2ArtifactSummary(artifact *core.ArtifactRecord) any {
	if artifact == nil {
		return nil
	}
	return map[string]any{"state": string(artifact.State), "purpose": string(artifact.Purpose), "retentionClass": artifact.RetentionClass}
}

func (c *sqlite2Context) tenantByID(ctx context.Context, tenantID core.TenantId) (*core.TenantRecord, error) {
	return c.standalone.Store.GetTenantByID(ctx, tenantID)
}

func (c *sqlite2Context) tenantKey(ctx context.Context) (core.TenantKey, error) {
	tenant, err := c.tenantByID(ctx, c.tenantID)
	if err != nil {
		return "", err
	}
	return tenant.TenantKey, nil
}

func sqlite2BackupMethod(operation map[string]any) sqlite.BackupMethod {
	if stringValue(operation["method"]) == "vacuum-into" {
		return sqlite.BackupMethodVacuumInto
	}
	return sqlite.BackupMethodOnlineBackup
}

func sqlite2KeyID(operation map[string]any) string {
	if encrypted, _ := operation["encrypted"].(bool); encrypted {
		return "sqlite2-key"
	}
	return ""
}

func (c *sqlite2Context) provision(ctx context.Context) error {
	_, err := c.standalone.ProvisionTenant(ctx, controlplane.ProvisionRequest{
		TenantID: c.tenantID, ActorRef: "sqlite2-tck", Reason: "conformance", TargetSchemaVersion: 1,
		DesiredSchemaSQL: sqlite2SchemaSQL, IdempotencyKey: "sqlite2-" + string(c.tenantID),
	})
	return err
}

func (c *sqlite2Context) withTenant(ctx context.Context, tenantID core.TenantId, fn func(*sqlite.Database) error) error {
	tenant, err := c.tenantByID(ctx, tenantID)
	if err != nil {
		return err
	}
	db, err := c.standalone.OpenTenantDatabase(ctx, tenant.TenantKey)
	if err != nil {
		return err
	}
	callbackErr := fn(db)
	closeErr := db.Close()
	return errors.Join(callbackErr, closeErr)
}

func (c *sqlite2Context) restore(ctx context.Context, artifactLabel string, kind core.RestoreKind, tenantID core.TenantId, idem string) (*controlplane.RestoreResult, error) {
	artifact, ok := c.artifacts[artifactLabel]
	if !ok {
		return nil, fmt.Errorf("artifact label %q is unavailable", artifactLabel)
	}
	options := controlplane.RestoreOptions{
		ArtifactID: artifact.ArtifactId, Kind: kind, TenantID: tenantID,
		ActorRef: "sqlite2-tck", Reason: "restore",
	}
	if kind == core.RestoreKindArchiveRestore || kind == core.RestoreKindRestoreTest {
		tenant, err := c.tenantByID(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		options.TargetTenantKey = &tenant.TenantKey
	}
	return c.standalone.RestoreArtifact(ctx, options, idem)
}

func (c *sqlite2Context) restoreOutput(ctx context.Context, result *controlplane.RestoreResult, tenantID core.TenantId) (map[string]any, error) {
	state := ""
	if result.Tenant != nil {
		state = string(result.Tenant.State)
	} else {
		tenant, err := c.tenantByID(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		state = string(tenant.State)
	}
	return map[string]any{"operation": string(result.Operation.State), "tenant": state}, nil
}

func (c *sqlite2Context) corruptArtifact(label string) error {
	artifact, ok := c.artifacts[label]
	if !ok {
		return fmt.Errorf("artifact label %q is unavailable", label)
	}
	rel, _ := artifact.Locator["path"].(string)
	if rel == "" {
		rel = filepath.Join("artifacts", string(artifact.ArtifactId)+".tdba")
	}
	path := filepath.Join(c.storageRoot, "artifact-transport", filepath.FromSlash(rel))
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() == 0 {
		return fmt.Errorf("artifact file is empty")
	}
	_, err = file.WriteAt([]byte{0x55}, info.Size()-1)
	return err
}

func (c *sqlite2Context) seedQueryShared(ctx context.Context) error {
	provisioned, err := c.standalone.ProvisionQueryTenant(ctx, controlplane.QueryProvisionRequest{
		TenantID: c.tenantID, DesiredSchemaSQL: sqlite2SchemaSQL, TargetSchemaVersion: 1,
		GroupSize: 64, IdempotencyKey: "sqlite2-query-" + string(c.tenantID), ActorRef: "sqlite2-tck",
	})
	if err != nil {
		return err
	}
	physicalIndex := uint32(provisioned.PhysicalShard.PhysicalShardIndex)
	firstShard := uint32(provisioned.PhysicalShard.FirstShardId)
	identity := sqlite.IdentityMetadata{
		NamespaceID: "standalone", ShardID: firstShard, DatabaseID: provisioned.SharedDatabase,
		Isolation: core.IsolationSQLiteQuery, PhysicalShardIndex: &physicalIndex,
		LifecycleGeneration: 1, MetadataVersion: sqlite.TenantDBMetadataVersion,
	}
	db, err := sqlite.OpenDatabase(ctx, c.standalone.Manager, sqlite.AcquireRequest{
		DatabaseID: provisioned.SharedDatabase, ShardID: firstShard, Type: sqlite.LeaseMaintenance,
		ExpectedIdentity: &identity, OwnerEpoch: provisioned.Placement.OwnerEpoch,
	})
	if err != nil {
		return err
	}
	tenantKey := string(provisioned.Tenant.TenantKey)
	_, firstErr := db.Exec(ctx, "INSERT INTO items(id,tenant_key,v) VALUES(?,?,?)", int64(1), tenantKey, "mine")
	var secondErr error
	if firstErr == nil {
		_, secondErr = db.Exec(ctx, "INSERT INTO items(id,tenant_key,v) VALUES(?,?,?)", int64(2), "other-tenant", "other")
	}
	closeErr := db.Close()
	return errors.Join(firstErr, secondErr, closeErr)
}

func (c *sqlite2Context) simulateInterrupted(ctx context.Context) error {
	tenant, err := c.tenantByID(ctx, c.tenantID)
	if err != nil {
		return err
	}
	id, err := core.NewOperationId()
	if err != nil {
		return err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	record := core.LifecycleOperationRecord{
		OperationId: id, IdempotencyKey: "interrupted-" + string(tenant.TenantKey), TenantKey: tenant.TenantKey,
		Kind: core.LifecycleOperationArchive, State: core.LifecycleOperationRunning, Checkpoint: core.JSONObject{},
		ActorRef: "sqlite2-tck", Reason: "simulated crash", CreatedAt: now, UpdatedAt: now, RecordVersion: 1,
	}
	_, err = c.standalone.Store.CreateLifecycleOperation(ctx, record, "interrupted-"+string(tenant.TenantKey))
	return err
}

func (c *sqlite2Context) auditScan() map[string]any {
	events := c.audit.Events()
	privacyClean := true
	redactor := core.NewPrivacyRedactor(string(c.tenantID), string(c.tenantID)+"-imported")
	for _, event := range events {
		if err := event.Validate(); err != nil {
			privacyClean = false
			continue
		}
		data, err := json.Marshal(event)
		if err != nil {
			privacyClean = false
			continue
		}
		var decoded any
		if err := json.Unmarshal(data, &decoded); err != nil || len(redactor.ScanObservability(decoded)) != 0 {
			privacyClean = false
		}
	}
	return map[string]any{"events": len(events) > 0, "privacyClean": privacyClean}
}

func executeSqlite2Operation(ctx context.Context, operation map[string]any, c *sqlite2Context) (any, error) {
	switch stringValue(operation["op"]) {
	case "provision":
		if err := c.provision(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"state": "active"}, nil

	case "insert":
		value := stringValue(operation["value"])
		if value == "" {
			value = "mine"
		}
		err := c.withTenant(ctx, c.tenantID, func(db *sqlite.Database) error {
			_, err := db.Exec(ctx, "INSERT INTO items(id,tenant_key,v) VALUES(?,?,?)", int64(1), "local", value)
			return err
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"inserted": true}, nil

	case "archive":
		tenantKey, err := c.tenantKey(ctx)
		if err != nil {
			return nil, err
		}
		result, err := c.standalone.ArchiveTenant(ctx, tenantKey, controlplane.ArchiveOptions{
			Method: sqlite2BackupMethod(operation), KeyID: sqlite2KeyID(operation), ActorRef: "sqlite2-tck", Reason: "archive",
		}, "archive-"+string(c.tenantID))
		if err != nil {
			return nil, err
		}
		artifact := result.Artifact
		c.artifacts["archive"] = artifact
		return map[string]any{"operation": string(result.Operation.State), "tenant": string(result.Tenant.State), "artifact": sqlite2ArtifactSummary(&artifact)}, nil

	case "export":
		tenantKey, err := c.tenantKey(ctx)
		if err != nil {
			return nil, err
		}
		tenant, err := c.tenantByID(ctx, c.tenantID)
		if err != nil {
			return nil, err
		}
		options := controlplane.ExportOptions{
			Method: sqlite2BackupMethod(operation), KeyID: sqlite2KeyID(operation), ActorRef: "sqlite2-tck", Reason: "export",
		}
		if tenant.Isolation == core.IsolationSQLiteQuery {
			options.Inventory = sqlite2Inventory()
		}
		result, err := c.standalone.ExportTenant(ctx, tenantKey, options, "export-"+string(c.tenantID))
		if err != nil {
			return nil, err
		}
		artifact := result.Artifact
		c.artifacts["export"] = artifact
		return map[string]any{"operation": string(result.Operation.State), "artifact": sqlite2ArtifactSummary(&artifact)}, nil

	case "restore-test":
		label := stringValue(operation["artifact"])
		if label == "" {
			label = "archive"
		}
		artifact, ok := c.artifacts[label]
		if !ok {
			return nil, fmt.Errorf("artifact label %q is unavailable", label)
		}
		result, err := c.restore(ctx, label, core.RestoreKindRestoreTest, c.tenantID, "restore-test-"+string(artifact.ArtifactId))
		if err != nil {
			return nil, err
		}
		return c.restoreOutput(ctx, result, c.tenantID)

	case "archive-restore":
		result, err := c.restore(ctx, "archive", core.RestoreKindArchiveRestore, c.tenantID, "restore-"+string(c.tenantID))
		if err != nil {
			return nil, err
		}
		return c.restoreOutput(ctx, result, c.tenantID)

	case "export-import":
		importedID := core.TenantId(string(c.tenantID) + "-imported")
		result, err := c.restore(ctx, "export", core.RestoreKindExportImport, importedID, "import-"+string(c.tenantID))
		if err != nil {
			return nil, err
		}
		return c.restoreOutput(ctx, result, importedID)

	case "rows":
		tenantID := c.tenantID
		if raw := stringValue(operation["tenantId"]); raw != "" {
			tenantID = core.TenantId(raw)
		}
		var result map[string]any
		err := c.withTenant(ctx, tenantID, func(db *sqlite.Database) error {
			rows := make([]string, 0)
			if err := db.Query(ctx, "SELECT v FROM items ORDER BY id", nil, func(rowsResult *sqlite.Rows) error {
				for rowsResult.Next() {
					var value string
					if err := rowsResult.Scan(&value); err != nil {
						return err
					}
					rows = append(rows, value)
				}
				return nil
			}); err != nil {
				return err
			}
			result = map[string]any{"rows": rows}
			return nil
		})
		if err != nil {
			return nil, err
		}
		return result, nil

	case "download-grant":
		artifact, ok := c.artifacts["export"]
		if !ok {
			return nil, fmt.Errorf("export artifact is unavailable")
		}
		grant, err := c.standalone.CreateDownloadGrant(ctx, artifact.ArtifactId, controlplane.DownloadGrantOptions{
			RequesterRef: "requester", MaxDownloads: 1,
		}, "download-grant-"+string(artifact.ArtifactId))
		if err != nil {
			return nil, err
		}
		_, stream, err := c.standalone.OpenArtifactDownload(ctx, grant.GrantId)
		if err != nil {
			return nil, err
		}
		if _, err := io.Copy(io.Discard, stream); err != nil {
			_ = stream.Close()
			return nil, err
		}
		if err := stream.Close(); err != nil {
			return nil, err
		}
		first, err := c.standalone.Store.GetDownloadGrant(ctx, grant.GrantId)
		if err != nil {
			return nil, err
		}
		second := ""
		_, secondStream, secondErr := c.standalone.OpenArtifactDownload(ctx, grant.GrantId)
		if secondStream != nil {
			_ = secondStream.Close()
		}
		if secondErr != nil {
			if code, ok := core.CodeOf(secondErr); ok {
				second = string(code)
			} else {
				second = "unexpected"
			}
		}
		return map[string]any{"delivery": string(grant.Delivery), "count": first.DownloadCount, "second": second}, nil

	case "corrupt-artifact":
		label := stringValue(operation["artifact"])
		if label == "" {
			label = "export"
		}
		if err := c.corruptArtifact(label); err != nil {
			return nil, err
		}
		return map[string]any{"corrupted": true}, nil

	case "erase":
		tenantKey, err := c.tenantKey(ctx)
		if err != nil {
			return nil, err
		}
		result, err := c.standalone.RequestErasure(ctx, tenantKey, controlplane.ErasureOptions{
			Inventory: sqlite2Inventory(), ActorRef: "sqlite2-tck", Reason: "erase",
		}, "erase-"+string(c.tenantID))
		if err != nil {
			return nil, err
		}
		// Tenant erasure deliberately removes the raw TenantId from the tenant
		// record. Inspect the post-erasure state through the pseudonymous key,
		// exactly as the TypeScript lifecycle result does.
		tenant, err := c.standalone.Store.GetTenantByKey(ctx, tenantKey)
		if err != nil {
			return nil, err
		}
		return map[string]any{"operation": string(result.Operation.State), "tenant": string(tenant.State), "erasure": string(result.Erasure.State)}, nil

	case "delete":
		tenantKey, err := c.tenantKey(ctx)
		if err != nil {
			return nil, err
		}
		result, err := c.standalone.DeleteTenantWithOptions(ctx, tenantKey, controlplane.DeleteOptions{
			ActorRef: "sqlite2-tck", Reason: "delete",
		}, "delete-"+string(c.tenantID))
		if err != nil {
			return nil, err
		}
		return map[string]any{"operation": string(result.Operation.State), "tenant": string(result.Tenant.State)}, nil

	case "purge-artifacts":
		tenantKey, err := c.tenantKey(ctx)
		if err != nil {
			return nil, err
		}
		operation, err := c.standalone.PurgeTenantArtifacts(ctx, tenantKey, "sqlite2-tck", "purge", "purge-"+string(c.tenantID), true)
		if err != nil {
			return nil, err
		}
		return map[string]any{"operation": string(operation.State)}, nil

	case "seed-query-shared":
		if err := c.seedQueryShared(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"seeded": true}, nil

	case "simulate-interrupted":
		if err := c.simulateInterrupted(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"simulated": true}, nil

	case "recover-interrupted":
		recovered, err := c.standalone.RecoverInterruptedOperations(ctx)
		if err != nil {
			return nil, err
		}
		states := make([]string, 0, len(recovered))
		codes := make([]string, 0, len(recovered))
		for _, item := range recovered {
			states = append(states, string(item.State))
			code := ""
			if item.ErrorCode != nil {
				code = string(*item.ErrorCode)
			}
			codes = append(codes, code)
		}
		return map[string]any{"count": len(recovered), "states": states, "errorCodes": codes}, nil

	case "audit-scan":
		return c.auditScan(), nil

	default:
		return nil, fmt.Errorf("unknown sqlite-2 operation %q", stringValue(operation["op"]))
	}
}

// RunSqlite2Vector executes one executable sqlite-2 lifecycle/artifact/privacy
// conformance vector against the real Go control plane, SQLite engine, and
// transfer implementation.
func RunSqlite2Vector(ctx context.Context, vector Vector) (VectorResult, error) {
	storageRoot, err := os.MkdirTemp("", "tenant-db-sqlite2-tck-")
	if err != nil {
		return VectorResult{}, err
	}
	defer os.RemoveAll(storageRoot)
	keySeed := bytes.Repeat([]byte{7}, 32)
	keyProvider, err := core.NewDeterministicKeyProvider(keySeed)
	if err != nil {
		return VectorResult{}, err
	}
	audit := core.NewMemoryAuditSink()
	standalone, err := controlplane.OpenStandalone(ctx, controlplane.StandaloneConfig{
		StorageRoot: storageRoot, InstanceID: "sqlite2-tck", KeyProvider: keyProvider, AuditSink: audit,
	})
	if err != nil {
		return VectorResult{}, err
	}
	defer standalone.Close(context.Background())

	c := &sqlite2Context{
		standalone: standalone, tenantID: core.TenantId(stringValue(vector.Setup["tenantId"])), storageRoot: storageRoot,
		artifacts: make(map[string]core.ArtifactRecord), audit: audit,
	}
	if c.tenantID == "" {
		c.tenantID = "sqlite2-tck-tenant"
	}
	expectedResults, _ := vector.Expect["results"].([]any)
	operations := make([]OperationResult, 0, len(vector.Operations))
	pass := true
	for index, operation := range vector.Operations {
		var expected any
		if index < len(expectedResults) {
			expected = expectedResults[index]
		}
		value, err := executeSqlite2Operation(ctx, operation, c)
		actual := resultEnvelope(value, err)
		status := OutcomeFail
		if canonicalDeepEqual(actual, expected) {
			status = OutcomePass
		} else {
			pass = false
		}
		operations = append(operations, OperationResult{
			Index: index, Operation: stringValue(operation["op"]), Status: status, Actual: actual, Expected: expected,
		})
	}
	status := OutcomeFail
	if pass {
		status = OutcomePass
	}
	return VectorResult{VectorID: vector.ID, Status: status, Operations: operations}, nil
}

// RunSqlite2Vectors loads and executes every *.json sqlite-2 vector in dir in
// deterministic filename order, then emits the TypeScript-compatible normalized
// machine-readable report shape.
func RunSqlite2Vectors(ctx context.Context, dir string) (*Report, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	files := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".json") {
			files = append(files, filepath.Join(dir, entry.Name()))
		}
	}
	sort.Strings(files)
	vectors := make([]LoadedVector, 0, len(files))
	for _, file := range files {
		loaded, err := loadVectorFile(file)
		if err != nil {
			return nil, err
		}
		vectors = append(vectors, loaded...)
	}
	report := &Report{ReportVersion: 1, Phase: "sqlite-2", Status: OutcomePass, Outcomes: make([]VectorResult, 0, len(vectors))}
	for _, item := range vectors {
		outcome, err := RunSqlite2Vector(ctx, item.Vector)
		if err != nil {
			return nil, err
		}
		report.add(outcome)
	}
	report.finish()
	return report, nil
}
