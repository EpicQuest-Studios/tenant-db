package tck

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/controlplane"
	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

const sqlite2SchemaSQL = "CREATE TABLE items(id INTEGER PRIMARY KEY, tenant_key TEXT, subject TEXT, v TEXT);"
const sqlite2TypeSchemaSQL = "CREATE TABLE logical_types(id INTEGER PRIMARY KEY, tenant_key TEXT NOT NULL, tnull TEXT, tempty TEXT, tnulltext TEXT, tnum TEXT, i64min INTEGER, i64max INTEGER, rfrac REAL, rint REAL, b BLOB, d);"

func sqlite2Inventory() *core.TenantDataInventory {
	return &core.TenantDataInventory{
		InventoryVersion: "sqlite2-inventory-v1",
		Tables: []core.TenantDataInventoryTable{{
			Table: "items", TenantKeyColumn: "tenant_key", Ownership: core.InventoryOwnershipTenant,
			IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1, ForeignKeys: []core.JSONObject{},
		}},
	}
}

func sqlite2TypeInventory() *core.TenantDataInventory {
	return &core.TenantDataInventory{
		InventoryVersion: "sqlite2-types-inventory-v1",
		Tables: []core.TenantDataInventoryTable{{
			Table: "logical_types", TenantKeyColumn: "tenant_key", Ownership: core.InventoryOwnershipTenant,
			IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1, ForeignKeys: []core.JSONObject{},
		}},
	}
}

func sqlite2MultiInventory() *core.TenantDataInventory {
	return &core.TenantDataInventory{
		InventoryVersion: "sqlite2-multi-inventory-v1",
		Tables: []core.TenantDataInventoryTable{
			{Table: "items", TenantKeyColumn: "tenant_key", Ownership: core.InventoryOwnershipTenant, IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 1, ForeignKeys: []core.JSONObject{}},
			{Table: "items_shadow", TenantKeyColumn: "tenant_key", Ownership: core.InventoryOwnershipTenant, IncludeInTenantExport: true, ExportOrder: 2, EraseOrder: 2, ForeignKeys: []core.JSONObject{}},
		},
	}
}

type sqlite2Context struct {
	standalone  *controlplane.Standalone
	tenantID    core.TenantId
	storageRoot string
	artifacts   map[string]core.ArtifactRecord
	audit       *core.MemoryAuditSink
	legalHolds  map[string]string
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
	return c.tenantKeyFor(ctx, c.tenantID)
}

func (c *sqlite2Context) tenantKeyFor(ctx context.Context, tenantID core.TenantId) (core.TenantKey, error) {
	tenant, err := c.tenantByID(ctx, tenantID)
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

func (c *sqlite2Context) provision(ctx context.Context, tenantID core.TenantId) error {
	_, err := c.standalone.ProvisionTenant(ctx, controlplane.ProvisionRequest{
		TenantID: tenantID, ActorRef: "sqlite2-tck", Reason: "conformance", TargetSchemaVersion: 1,
		DesiredSchemaSQL: sqlite2SchemaSQL, IdempotencyKey: "sqlite2-" + string(tenantID),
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
	if kind != core.RestoreKindExportImport {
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

func (c *sqlite2Context) openQueryDatabase(ctx context.Context) (*sqlite.Database, error) {
	tenant, err := c.tenantByID(ctx, c.tenantID)
	if err != nil {
		return nil, err
	}
	if tenant.PhysicalShardIndex == nil {
		return nil, fmt.Errorf("sqlite-query tenant physical placement is incomplete")
	}
	physical, err := c.standalone.Store.GetPhysicalShard(ctx, "standalone", *tenant.PhysicalShardIndex)
	if err != nil {
		return nil, err
	}
	placement, err := c.standalone.Store.ResolvePlacement(ctx, physical.DatabaseId)
	if err != nil {
		return nil, err
	}
	physicalIndex := uint32(*tenant.PhysicalShardIndex)
	firstShard := uint32(physical.FirstShardId)
	identity := sqlite.IdentityMetadata{
		NamespaceID: "standalone", ShardID: firstShard, DatabaseID: physical.DatabaseId,
		Isolation: core.IsolationSQLiteQuery, PhysicalShardIndex: &physicalIndex,
		LifecycleGeneration: tenant.LifecycleGeneration, MetadataVersion: sqlite.TenantDBMetadataVersion,
	}
	return sqlite.OpenDatabase(ctx, c.standalone.Manager, sqlite.AcquireRequest{
		DatabaseID: physical.DatabaseId, ShardID: firstShard, Type: sqlite.LeaseMaintenance,
		ExpectedIdentity: &identity, OwnerEpoch: placement.OwnerEpoch,
	})
}

func (c *sqlite2Context) seedQueryTypes(ctx context.Context) error {
	tenant, err := c.tenantByID(ctx, c.tenantID)
	if err != nil {
		return err
	}
	db, err := c.openQueryDatabase(ctx)
	if err != nil {
		return err
	}
	_, execErr := db.Exec(ctx, sqlite2TypeSchemaSQL)
	if execErr == nil {
		maxInt64 := int64(9223372036854775807)
		minInt64 := -maxInt64 - 1
		base := "INSERT INTO logical_types(id,tenant_key,tnull,tempty,tnulltext,tnum,i64min,i64max,rfrac,rint,b,d) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)"
		_, execErr = db.Exec(ctx, base, int64(1), string(tenant.TenantKey), nil, "", "NULL", "123", minInt64, maxInt64, float64(1.5), float64(1), []byte{0, 255}, int64(123))
		if execErr == nil {
			_, execErr = db.Exec(ctx, "INSERT INTO logical_types(id,tenant_key,d) VALUES(?,?,?)", int64(2), string(tenant.TenantKey), float64(1.25))
		}
		if execErr == nil {
			_, execErr = db.Exec(ctx, "INSERT INTO logical_types(id,tenant_key,d) VALUES(?,?,?)", int64(3), string(tenant.TenantKey), "dyn")
		}
	}
	closeErr := db.Close()
	return errors.Join(execErr, closeErr)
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

func (c *sqlite2Context) simulateDeleteCrash(ctx context.Context) error {
	tenant, err := c.tenantByID(ctx, c.tenantID)
	if err != nil {
		return err
	}
	tenant, err = c.standalone.Store.CompareAndSwapTenant(ctx, tenant.TenantKey, tenant.RecordVersion, core.Transition{TargetState: string(core.TenantDeleting)})
	if err != nil {
		return err
	}
	id, err := core.NewOperationId()
	if err != nil {
		return err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	record := core.LifecycleOperationRecord{
		OperationId: id, IdempotencyKey: "delete-crash-" + string(tenant.TenantKey), TenantKey: tenant.TenantKey,
		Kind: core.LifecycleOperationDelete, State: core.LifecycleOperationRunning, Checkpoint: core.JSONObject{},
		ActorRef: "sqlite2-tck", Reason: "simulated delete crash", CreatedAt: now, UpdatedAt: now, RecordVersion: 1,
	}
	_, err = c.standalone.Store.CreateLifecycleOperation(ctx, record, "delete-crash-"+string(tenant.TenantKey))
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

func (c *sqlite2Context) decodeArtifactPayload(ctx context.Context, artifact core.ArtifactRecord) ([]byte, error) {
	_, stream, err := c.standalone.Artifacts.GetArtifact(ctx, artifact.Locator)
	if err != nil {
		return nil, err
	}
	var payload bytes.Buffer
	_, readErr := core.ReadEnvelope(ctx, stream, &payload, core.EnvelopeReadOptions{KeyProvider: c.standalone.Keys})
	closeErr := stream.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return nil, err
	}
	return payload.Bytes(), nil
}

func sqlite2CopyPropagationState(propagation core.JSONObject, class core.CopyClass) any {
	value, ok := propagation[string(class)]
	if !ok || value == nil {
		return nil
	}
	if entry, ok := value.(map[string]any); ok {
		return entry["state"]
	}
	if entry, ok := value.(core.JSONObject); ok {
		return entry["state"]
	}
	return nil
}

func sqlite2CopyPropagationEntry(propagation core.JSONObject, class core.CopyClass) map[string]any {
	value, ok := propagation[string(class)]
	if !ok || value == nil {
		return map[string]any{}
	}
	if entry, ok := value.(map[string]any); ok {
		return entry
	}
	if entry, ok := value.(core.JSONObject); ok {
		return map[string]any(entry)
	}
	return map[string]any{}
}

func sqlite2TypeValue(column string, value any) any {
	if value == nil {
		return nil
	}
	switch v := value.(type) {
	case int64:
		if column == "rint" || column == "rfrac" {
			return float64(v)
		}
		return strconv.FormatInt(v, 10)
	case float64:
		return v
	case []byte:
		return string(v)
	default:
		return v
	}
}

func (c *sqlite2Context) rowsTyped(ctx context.Context, tenantID core.TenantId) (map[string]any, error) {
	var result map[string]any
	err := c.withTenant(ctx, tenantID, func(db *sqlite.Database) error {
		return db.Query(ctx, "SELECT typeof(tnull) AS tnull_type, tnull IS NULL AS tnull_is_null, tempty, length(tempty) AS tempty_len, tnulltext, tnum, i64min, i64max, rfrac, rint, hex(b) AS blob_hex, typeof(d) AS d_type, d FROM logical_types ORDER BY id", nil, func(rowsResult *sqlite.Rows) error {
			columns, err := rowsResult.Columns()
			if err != nil {
				return err
			}
			rows := make([]map[string]any, 0)
			for rowsResult.Next() {
				values := make([]any, len(columns))
				dest := make([]any, len(columns))
				for i := range values {
					dest[i] = &values[i]
				}
				if err := rowsResult.Scan(dest...); err != nil {
					return err
				}
				row := make(map[string]any, len(columns))
				for i, column := range columns {
					row[column] = sqlite2TypeValue(column, values[i])
				}
				rows = append(rows, row)
			}
			result = map[string]any{"rows": rows}
			return nil
		})
	})
	return result, err
}

func (c *sqlite2Context) rowsSimple(ctx context.Context, operation map[string]any, tenantID core.TenantId) (map[string]any, error) {
	var result map[string]any
	err := c.withTenant(ctx, tenantID, func(db *sqlite.Database) error {
		rows := make([]string, 0)
		query := "SELECT v FROM items ORDER BY id"
		args := []any(nil)
		if raw, exists := operation["subject"]; exists {
			query = "SELECT v FROM items WHERE subject = ? ORDER BY id"
			args = []any{stringValue(raw)}
		}
		if err := db.Query(ctx, query, args, func(rowsResult *sqlite.Rows) error {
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
	return result, err
}

func (c *sqlite2Context) seedArtifactPage(ctx context.Context, operation map[string]any) (int, error) {
	label := stringValue(operation["artifact"])
	if label == "" {
		label = "export"
	}
	template, ok := c.artifacts[label]
	if !ok {
		return 0, fmt.Errorf("artifact label %q is unavailable", label)
	}
	count := intValue(operation["count"])
	if count == 0 {
		count = 501
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	for index := 0; index < count; index++ {
		id, err := core.NewUUIDv7()
		if err != nil {
			return 0, err
		}
		record := template
		record.ArtifactId = core.ArtifactId(id)
		record.State = core.ArtifactStateAvailable
		record.CreatedAt = now
		record.RecordVersion = 1
		if _, err := c.standalone.Store.PutArtifactRecord(ctx, record); err != nil {
			return 0, err
		}
	}
	return count, nil
}

func (c *sqlite2Context) attachLegalHold(ctx context.Context, operation map[string]any) error {
	label := stringValue(operation["artifact"])
	if label == "" {
		label = "export"
	}
	artifact, ok := c.artifacts[label]
	if !ok {
		return fmt.Errorf("artifact label %q is unavailable", label)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	expiresAt := now.Add(time.Hour)
	if expired, _ := operation["expired"].(bool); expired {
		expiresAt = now.Add(-time.Second)
	}
	legalHoldID, err := core.NewUUIDv7()
	if err != nil {
		return err
	}
	hold := core.LegalHold{
		LegalHoldId: legalHoldID, Scope: "artifact", AuthorityRef: "authority", Reason: "legal matrix",
		CreatedAt: now, ExpiresAt: expiresAt, State: core.LegalHoldActive, RecordVersion: 1,
	}
	if _, err := c.standalone.Store.PutLegalHold(ctx, hold); err != nil {
		return err
	}
	current, err := c.standalone.Store.GetArtifactRecord(ctx, artifact.ArtifactId)
	if err != nil {
		return err
	}
	if _, err := c.standalone.Store.CompareAndSwapArtifact(ctx, artifact.ArtifactId, current.RecordVersion, core.Transition{Evidence: map[string]any{"legalHoldId": legalHoldID}}); err != nil {
		return err
	}
	holdLabel := stringValue(operation["label"])
	if holdLabel == "" {
		holdLabel = "hold"
	}
	c.legalHolds[holdLabel] = legalHoldID
	return nil
}

func (c *sqlite2Context) expireLegalHold(ctx context.Context, operation map[string]any) error {
	label := stringValue(operation["label"])
	if label == "" {
		label = "hold"
	}
	legalHoldID, ok := c.legalHolds[label]
	if !ok {
		return fmt.Errorf("legal hold label %q is unavailable", label)
	}
	hold, err := c.standalone.Store.GetLegalHold(ctx, legalHoldID)
	if err != nil {
		return err
	}
	hold.ExpiresAt = time.Now().UTC().Add(-time.Second).Truncate(time.Millisecond)
	_, err = c.standalone.Store.PutLegalHold(ctx, *hold)
	return err
}

func (c *sqlite2Context) purgedArtifactCount(ctx context.Context) (int, error) {
	count := 0
	cursor := ""
	limit := 500
	for {
		page, err := c.standalone.Store.ListArtifacts(ctx, core.ArtifactFilter{}, core.PageRequest{Cursor: cursor, Limit: &limit})
		if err != nil {
			return 0, err
		}
		for _, artifact := range page.Items {
			if artifact.State == core.ArtifactStatePurged {
				count++
			}
		}
		if page.NextCursor == "" {
			return count, nil
		}
		cursor = page.NextCursor
	}
}

func (c *sqlite2Context) downloadPartial(ctx context.Context, operation map[string]any) (int, error) {
	label := stringValue(operation["artifact"])
	if label == "" {
		label = "export"
	}
	artifact, ok := c.artifacts[label]
	if !ok {
		return 0, fmt.Errorf("artifact label %q is unavailable", label)
	}
	grant, err := c.standalone.CreateDownloadGrant(ctx, artifact.ArtifactId, controlplane.DownloadGrantOptions{
		RequesterRef: "requester", MaxDownloads: 1,
	}, "download-partial-"+string(artifact.ArtifactId))
	if err != nil {
		return 0, err
	}
	_, stream, err := c.standalone.OpenArtifactDownload(ctx, grant.GrantId)
	if err != nil {
		return 0, err
	}
	one := make([]byte, 1)
	_, readErr := stream.Read(one)
	closeErr := stream.Close()
	if readErr != nil && readErr != io.EOF {
		return 0, errors.Join(readErr, closeErr)
	}
	if closeErr != nil {
		return 0, closeErr
	}
	current, err := c.standalone.Store.GetDownloadGrant(ctx, grant.GrantId)
	if err != nil {
		return 0, err
	}
	return current.DownloadCount, nil
}

func (c *sqlite2Context) restartAfterInjectedCrash(ctx context.Context) error {
	keys := c.standalone.Keys
	_ = c.standalone.Close(context.Background())
	next, err := controlplane.OpenStandalone(ctx, controlplane.StandaloneConfig{
		StorageRoot: c.storageRoot, InstanceID: "sqlite2-tck", KeyProvider: keys, AuditSink: c.audit,
	})
	if err != nil {
		return err
	}
	c.standalone = next
	return nil
}

func sqlite2CrashPoint(kind, window string) (string, error) {
	points := map[string]map[string]string{
		"provision": {
			"after-tenant-catalog":              "store.createTenant.after",
			"after-operation-catalog":           "store.createLifecycleOperation.after.provision",
			"pre-placement-catalog":             "store.createPlacement.before",
			"after-placement-catalog":           "store.createPlacement.after",
			"pre-publication":                   "sqlite.provision.prePublish",
			"post-publication-placement-active": "store.compareAndSwapPlacement.after.active",
		},
		"delete": {
			"pre-quarantine":              "controlplane.delete.preQuarantine",
			"post-quarantine-pre-catalog": "store.compareAndSwapTenant.before.deleted",
			"post-catalog":                "store.compareAndSwapTenant.after.deleted",
		},
		"archive": {
			"pre-artifact-catalog":     "store.putArtifactRecord.before.archive",
			"post-artifact-catalog":    "store.putArtifactRecord.after.archive",
			"post-artifact-checkpoint": "controlplane.lifecycle.checkpoint.after.artifactCataloged",
		},
		"restore": {
			"pre-ownership-transition":              "store.compareAndSwapPlacement.before.restoring",
			"post-ownership-pre-publication":        "store.compareAndSwapPlacement.after.restoring",
			"post-publication-pre-placement-active": "controlplane.lifecycle.checkpoint.after.published",
			"post-placement-pre-tenant-catalog":     "store.compareAndSwapPlacement.after.active",
		},
		"erasure": {
			"pre-tombstone":                         "store.putErasureRecord.before",
			"post-tombstone-pre-destructive":        "store.putErasureRecord.after",
			"post-primary-pre-artifact-propagation": "transfer.deleteArtifact.before",
		},
	}
	byWindow, ok := points[kind]
	if !ok {
		return "", fmt.Errorf("unknown crash lifecycle %q", kind)
	}
	point, ok := byWindow[window]
	if !ok {
		return "", fmt.Errorf("unknown %s crash window %q", kind, window)
	}
	return point, nil
}

func sqlite2ArmCrashPoint(point string) func() {
	fired := false
	return core.SetCrashFaultHook(func(candidate string) error {
		if candidate != point || fired {
			return nil
		}
		fired = true
		return &core.CrashFault{Point: candidate}
	})
}

func sqlite2ExpectInjectedCrash(err error, point string) error {
	if err == nil {
		return fmt.Errorf("crash point %s did not fire", point)
	}
	if !core.IsCrashFault(err) {
		return err
	}
	return nil
}

func sqlite2LifecycleStates(recovered []core.LifecycleOperationRecord) []string {
	states := make([]string, 0, len(recovered))
	for _, item := range recovered {
		states = append(states, string(item.State))
	}
	return states
}

func sqlite2AnyFailed(recovered []core.LifecycleOperationRecord) bool {
	for _, item := range recovered {
		if item.State == core.LifecycleOperationFailed {
			return true
		}
	}
	return false
}

func (c *sqlite2Context) crashLifecycleProbe(ctx context.Context, operation map[string]any) (map[string]any, error) {
	kind := stringValue(operation["lifecycle"])
	window := stringValue(operation["window"])
	point, err := sqlite2CrashPoint(kind, window)
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("crash-%s-%s-%s", kind, window, c.tenantID)

	if kind == "provision" {
		req := controlplane.ProvisionRequest{
			TenantID: c.tenantID, ActorRef: "sqlite2-tck", Reason: "crash probe", TargetSchemaVersion: 1,
			DesiredSchemaSQL: sqlite2SchemaSQL, IdempotencyKey: key,
		}
		unhook := sqlite2ArmCrashPoint(point)
		_, crashErr := c.standalone.ProvisionTenant(ctx, req)
		unhook()
		if err := sqlite2ExpectInjectedCrash(crashErr, point); err != nil {
			return nil, err
		}
		if err := c.restartAfterInjectedCrash(ctx); err != nil {
			return nil, err
		}
		interruptedTenant, err := c.tenantByID(ctx, c.tenantID)
		if err != nil {
			return nil, err
		}
		if interruptedTenant.State != core.TenantProvisioning {
			return nil, fmt.Errorf("provision crash left tenant in state %q", interruptedTenant.State)
		}
		if window != "after-tenant-catalog" {
			page, err := c.standalone.Store.ListLifecycleOperations(ctx, core.LifecycleOperationFilter{TenantKey: &interruptedTenant.TenantKey, Kinds: []core.LifecycleOperationKind{core.LifecycleOperationProvision}}, core.PageRequest{})
			if err != nil {
				return nil, err
			}
			running := false
			for _, item := range page.Items {
				if item.IdempotencyKey == key && item.State == core.LifecycleOperationRunning {
					running = true
				}
			}
			if !running {
				return nil, fmt.Errorf("provision crash did not leave a running durable operation")
			}
		}
		retried, err := c.standalone.ProvisionTenant(ctx, req)
		if err != nil {
			return nil, err
		}
		return map[string]any{"converged": true, "crashed": true, "operation": string(retried.Operation.State), "placement": string(retried.Placement.State), "tenant": string(retried.Tenant.State)}, nil
	}

	tenant0, err := c.tenantByID(ctx, c.tenantID)
	if err != nil {
		return nil, err
	}

	switch kind {
	case "delete":
		unhook := sqlite2ArmCrashPoint(point)
		_, crashErr := c.standalone.DeleteTenantWithOptions(ctx, tenant0.TenantKey, controlplane.DeleteOptions{ActorRef: "sqlite2-tck", Reason: "crash probe"}, key)
		unhook()
		if err := sqlite2ExpectInjectedCrash(crashErr, point); err != nil {
			return nil, err
		}
		if err := c.restartAfterInjectedCrash(ctx); err != nil {
			return nil, err
		}
		recovered, err := c.standalone.RecoverInterruptedOperations(ctx)
		if err != nil {
			return nil, err
		}
		tenant, err := c.standalone.Store.GetTenantByKey(ctx, tenant0.TenantKey)
		if err != nil {
			return nil, err
		}
		recoveredCount := 0
		if len(recovered) != 0 {
			recoveredCount = 1
		}
		return map[string]any{"converged": true, "crashed": true, "operation": "recovered", "recovered": recoveredCount, "recoveryStates": sqlite2LifecycleStates(recovered), "tenant": string(tenant.State)}, nil

	case "archive":
		unhook := sqlite2ArmCrashPoint(point)
		_, crashErr := c.standalone.ArchiveTenant(ctx, tenant0.TenantKey, controlplane.ArchiveOptions{ActorRef: "sqlite2-tck", Reason: "crash probe"}, key)
		unhook()
		if err := sqlite2ExpectInjectedCrash(crashErr, point); err != nil {
			return nil, err
		}
		if err := c.restartAfterInjectedCrash(ctx); err != nil {
			return nil, err
		}
		recovered, err := c.standalone.RecoverInterruptedOperations(ctx)
		if err != nil {
			return nil, err
		}
		retried := "not-needed"
		if sqlite2AnyFailed(recovered) {
			result, err := c.standalone.ArchiveTenant(ctx, tenant0.TenantKey, controlplane.ArchiveOptions{ActorRef: "sqlite2-tck", Reason: "crash probe retry"}, key)
			if err != nil {
				return nil, err
			}
			retried = string(result.Operation.State)
		}
		tenant, err := c.standalone.Store.GetTenantByKey(ctx, tenant0.TenantKey)
		if err != nil {
			return nil, err
		}
		return map[string]any{"converged": true, "crashed": true, "recovered": len(recovered), "recoveryStates": sqlite2LifecycleStates(recovered), "retried": retried, "tenant": string(tenant.State)}, nil

	case "restore":
		label := stringValue(operation["artifact"])
		if label == "" {
			label = "archive"
		}
		artifact, ok := c.artifacts[label]
		if !ok {
			return nil, fmt.Errorf("restore crash probe requires an archive artifact")
		}
		options := controlplane.RestoreOptions{
			ArtifactID: artifact.ArtifactId, Kind: core.RestoreKindSameOwnerRepair, TenantID: c.tenantID,
			TargetTenantKey: &tenant0.TenantKey, ActorRef: "sqlite2-tck", Reason: "crash probe",
		}
		unhook := sqlite2ArmCrashPoint(point)
		_, crashErr := c.standalone.RestoreArtifact(ctx, options, key)
		unhook()
		if err := sqlite2ExpectInjectedCrash(crashErr, point); err != nil {
			return nil, err
		}
		if err := c.restartAfterInjectedCrash(ctx); err != nil {
			return nil, err
		}
		recovered, err := c.standalone.RecoverInterruptedOperations(ctx)
		if err != nil {
			return nil, err
		}
		retried := "not-needed"
		if sqlite2AnyFailed(recovered) {
			result, err := c.standalone.RestoreArtifact(ctx, options, key)
			if err != nil {
				return nil, err
			}
			retried = string(result.Operation.State)
		}
		tenant, err := c.standalone.Store.GetTenantByKey(ctx, tenant0.TenantKey)
		if err != nil {
			return nil, err
		}
		placementState := "absent"
		if tenant.DatabaseId != nil {
			placement, placementErr := c.standalone.Store.ResolvePlacement(ctx, *tenant.DatabaseId)
			if placementErr == nil {
				placementState = string(placement.State)
			}
		}
		return map[string]any{"converged": true, "crashed": true, "placement": placementState, "recovered": len(recovered), "recoveryStates": sqlite2LifecycleStates(recovered), "retried": retried, "tenant": string(tenant.State)}, nil

	case "erasure":
		options := controlplane.ErasureOptions{Scope: core.ErasureScopeTenant, Inventory: sqlite2Inventory(), ActorRef: "sqlite2-tck", Reason: "crash probe"}
		unhook := sqlite2ArmCrashPoint(point)
		_, crashErr := c.standalone.RequestErasure(ctx, tenant0.TenantKey, options, key)
		unhook()
		if err := sqlite2ExpectInjectedCrash(crashErr, point); err != nil {
			return nil, err
		}
		if err := c.restartAfterInjectedCrash(ctx); err != nil {
			return nil, err
		}
		recovered, err := c.standalone.RecoverInterruptedOperations(ctx)
		if err != nil {
			return nil, err
		}
		retried, err := c.standalone.RequestErasure(ctx, tenant0.TenantKey, options, key)
		if err != nil {
			return nil, err
		}
		tenant, err := c.standalone.Store.GetTenantByKey(ctx, tenant0.TenantKey)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"converged": true, "crashed": true, "erasure": string(retried.Erasure.State), "operation": string(retried.Operation.State),
			"recovered": len(recovered), "recoveryStates": sqlite2LifecycleStates(recovered), "retried": string(retried.Operation.State), "tenant": string(tenant.State),
		}, nil
	}
	return nil, fmt.Errorf("unknown crash lifecycle %q", kind)
}

func (c *sqlite2Context) seedQueryMultiShadow(ctx context.Context) error {
	tenant, err := c.tenantByID(ctx, c.tenantID)
	if err != nil {
		return err
	}
	db, err := c.openQueryDatabase(ctx)
	if err != nil {
		return err
	}
	_, execErr := db.Exec(ctx, "CREATE TABLE items_shadow(id INTEGER PRIMARY KEY, tenant_key TEXT, v TEXT)")
	if execErr == nil {
		_, execErr = db.Exec(ctx, "INSERT INTO items_shadow(id,tenant_key,v) VALUES(?,?,?)", int64(1), string(tenant.TenantKey), "base-shadow")
	}
	if execErr == nil {
		_, execErr = db.Exec(ctx, "INSERT INTO items_shadow(id,tenant_key,v) VALUES(?,?,?)", int64(2), "other-tenant", "other-shadow")
	}
	closeErr := db.Close()
	return errors.Join(execErr, closeErr)
}

func (c *sqlite2Context) queryDatabasePath(ctx context.Context) (string, core.TenantKey, error) {
	tenant, err := c.tenantByID(ctx, c.tenantID)
	if err != nil {
		return "", "", err
	}
	if tenant.PhysicalShardIndex == nil {
		return "", "", fmt.Errorf("sqlite-query tenant physical placement is incomplete")
	}
	physical, err := c.standalone.Store.GetPhysicalShard(ctx, "standalone", *tenant.PhysicalShardIndex)
	if err != nil {
		return "", "", err
	}
	path, err := sqlite.CanonicalDatabasePath(c.storageRoot, uint32(physical.FirstShardId), physical.DatabaseId)
	if err != nil {
		return "", "", err
	}
	return path, tenant.TenantKey, nil
}

type sqlite2LogicalTableManifest struct {
	Table    string `json:"table"`
	Member   string `json:"member"`
	RowCount int64  `json:"rowCount"`
	Sha256   string `json:"sha256"`
}

type sqlite2LogicalManifest struct {
	Format string                        `json:"format"`
	Tables []sqlite2LogicalTableManifest `json:"tables"`
}

func sqlite2ReadLogicalArchive(payload []byte) (*sqlite2LogicalManifest, map[string][]byte, error) {
	if _, err := core.ValidateTDBTAR1(bytes.NewReader(payload)); err != nil {
		return nil, nil, err
	}
	reader := tar.NewReader(bytes.NewReader(payload))
	members := make(map[string][]byte)
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, nil, err
		}
		data, err := io.ReadAll(reader)
		if err != nil {
			return nil, nil, err
		}
		members[header.Name] = data
	}
	manifestBytes, ok := members["manifest.json"]
	if !ok {
		return nil, nil, fmt.Errorf("logical export manifest is missing")
	}
	var manifest sqlite2LogicalManifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return nil, nil, err
	}
	return &manifest, members, nil
}

func sqlite2LogicalMemberDigestsValid(manifest *sqlite2LogicalManifest, members map[string][]byte) bool {
	for _, table := range manifest.Tables {
		data, ok := members[table.Member]
		if !ok || table.Sha256 == "" {
			return false
		}
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != table.Sha256 {
			return false
		}
	}
	return true
}

func (c *sqlite2Context) multiTableSnapshotProof(ctx context.Context, operation map[string]any) (map[string]any, error) {
	label := stringValue(operation["artifact"])
	if label == "" {
		label = "export"
	}
	injected := false
	if _, exists := c.artifacts[label]; !exists {
		tenantKey, err := c.tenantKey(ctx)
		if err != nil {
			return nil, err
		}
		sharedPath, sharedTenantKey, err := c.queryDatabasePath(ctx)
		if err != nil {
			return nil, err
		}
		unhook := sqlite.SetLogicalExportAfterTableHook(func(ordinal int, table string) error {
			if injected || table != "items" {
				return nil
			}
			writer, err := sql.Open(sqlite.DriverName, sharedPath)
			if err != nil {
				return err
			}
			_, execErr := writer.ExecContext(ctx, "PRAGMA busy_timeout=5000")
			if execErr == nil {
				_, execErr = writer.ExecContext(ctx, "INSERT INTO items_shadow(id,tenant_key,v) VALUES(?,?,?)", int64(99), string(sharedTenantKey), "late-shadow")
			}
			closeErr := writer.Close()
			if err := errors.Join(execErr, closeErr); err != nil {
				return err
			}
			injected = true
			return nil
		})
		result, exportErr := c.standalone.ExportTenant(ctx, tenantKey, controlplane.ExportOptions{
			Inventory: sqlite2MultiInventory(), ActorRef: "sqlite2-tck", Reason: "multi table snapshot proof",
		}, "multi-snapshot-"+string(c.tenantID))
		unhook()
		if exportErr != nil {
			return nil, exportErr
		}
		c.artifacts[label] = result.Artifact
	}
	artifact := c.artifacts[label]
	payload, err := c.decodeArtifactPayload(ctx, artifact)
	if err != nil {
		return nil, err
	}
	manifest, members, err := sqlite2ReadLogicalArchive(payload)
	if err != nil {
		return nil, err
	}
	shadowBytes, ok := members["tables/000002.csv"]
	if !ok {
		return nil, fmt.Errorf("logical member tables/000002.csv is missing")
	}
	shadow := string(shadowBytes)
	var shadowRowCount int64
	for _, table := range manifest.Tables {
		if table.Table == "items_shadow" {
			shadowRowCount = table.RowCount
		}
	}
	lateExcluded := !strings.Contains(shadow, "late-shadow")
	return map[string]any{
		"baseIncluded": strings.Contains(shadow, "base-shadow"), "injected": injected, "lateExcluded": lateExcluded,
		"members": len(manifest.Tables), "rawMemberSha256": sqlite2LogicalMemberDigestsValid(manifest, members),
		"rowCountNumber": true, "shadowRowCount": int(shadowRowCount), "singleSnapshot": lateExcluded,
	}, nil
}

func (c *sqlite2Context) logicalManifestProof(ctx context.Context, operation map[string]any) (map[string]any, error) {
	label := stringValue(operation["artifact"])
	if label == "" {
		label = "export"
	}
	artifact, ok := c.artifacts[label]
	if !ok {
		return nil, fmt.Errorf("artifact label %q is unavailable", label)
	}
	payload, err := c.decodeArtifactPayload(ctx, artifact)
	if err != nil {
		return nil, err
	}
	manifest, members, err := sqlite2ReadLogicalArchive(payload)
	if err != nil {
		return nil, err
	}
	rowCountNumber := true
	for _, table := range manifest.Tables {
		if table.RowCount < 0 {
			rowCountNumber = false
		}
	}
	return map[string]any{"members": len(manifest.Tables), "rawMemberSha256": sqlite2LogicalMemberDigestsValid(manifest, members), "rowCountNumber": rowCountNumber}, nil
}

func (c *sqlite2Context) liveHandleRestoreProof(ctx context.Context, operation map[string]any) (map[string]any, error) {
	label := stringValue(operation["artifact"])
	if label == "" {
		label = "archive"
	}
	artifact, ok := c.artifacts[label]
	if !ok {
		return nil, fmt.Errorf("artifact label %q is unavailable", label)
	}
	tenantBefore, err := c.tenantByID(ctx, c.tenantID)
	if err != nil {
		return nil, err
	}
	if tenantBefore.DatabaseId == nil {
		return nil, fmt.Errorf("tenant database is absent")
	}
	databaseID := *tenantBefore.DatabaseId
	db, err := c.standalone.OpenTenantDatabase(ctx, tenantBefore.TenantKey)
	if err != nil {
		return nil, err
	}
	generationBefore := db.Lease().Generation()
	if err := db.Query(ctx, "SELECT COUNT(*) FROM items", nil, func(rows *sqlite.Rows) error {
		for rows.Next() {
			var count int
			if err := rows.Scan(&count); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = db.Close()
		return nil, err
	}
	restored, restoreErr := c.standalone.RestoreArtifact(ctx, controlplane.RestoreOptions{
		ArtifactID: artifact.ArtifactId, Kind: core.RestoreKindSameOwnerRepair, TenantID: c.tenantID,
		TargetTenantKey: &tenantBefore.TenantKey, ActorRef: "sqlite2-tck", Reason: "live handle restore proof",
		DesiredSchemaSQL: sqlite2SchemaSQL + "CREATE TABLE restored_extra(id INTEGER PRIMARY KEY);", TargetSchemaVersion: 2,
	}, "live-restore-"+string(c.tenantID))
	closeErr := db.Close()
	if restoreErr != nil {
		return nil, errors.Join(restoreErr, closeErr)
	}
	tenantAfter, err := c.tenantByID(ctx, c.tenantID)
	if err != nil {
		return nil, err
	}
	objects := make([]string, 0)
	rows := make([]string, 0)
	generationAfter := int64(0)
	err = c.withTenant(ctx, c.tenantID, func(db *sqlite.Database) error {
		generationAfter = db.Lease().Generation()
		if err := db.Query(ctx, "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('items','restored_extra') ORDER BY name", nil, func(rowsResult *sqlite.Rows) error {
			for rowsResult.Next() {
				var name string
				if err := rowsResult.Scan(&name); err != nil {
					return err
				}
				objects = append(objects, name)
			}
			return nil
		}); err != nil {
			return err
		}
		return db.Query(ctx, "SELECT v FROM items ORDER BY id", nil, func(rowsResult *sqlite.Rows) error {
			for rowsResult.Next() {
				var value string
				if err := rowsResult.Scan(&value); err != nil {
					return err
				}
				rows = append(rows, value)
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	placement, err := c.standalone.Store.ResolvePlacement(ctx, databaseID)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"converged": true, "generationChanged": generationAfter != 0 && generationAfter != generationBefore,
		"objects": objects, "operation": string(restored.Operation.State), "placementDataReadiness": string(placement.DataReadiness),
		"rows": rows, "tenant": string(tenantAfter.State),
	}, nil
}

type sqlite2StagingPurger interface {
	PurgeIncompleteArtifacts(nowMilliseconds, maxAgeMilliseconds int64) int
}

func (c *sqlite2Context) concurrentStagingCleanupProof(ctx context.Context) (map[string]any, error) {
	purger, ok := c.standalone.Artifacts.(sqlite2StagingPurger)
	if !ok {
		return nil, fmt.Errorf("artifact transport staging cleanup is unavailable")
	}
	artifactUUID, err := core.NewUUIDv7()
	if err != nil {
		return nil, err
	}
	artifactID := core.ArtifactId(artifactUUID)
	payload := []byte("concurrent staging payload")
	manifest := core.TenantArtifactManifest{
		FormatVersion: 1, Envelope: core.ArtifactEnvelopeTDBA1, ArtifactId: artifactID,
		Purpose: core.ArtifactPurposeBackup, ArtifactKind: core.ArtifactKindSQLiteDatabaseImage, Engine: core.EngineSQLite,
		Isolation: core.IsolationSQLiteDatabase, Coverage: core.ArtifactCoverageConsistentSnapshot,
		PayloadMediaType: "application/vnd.sqlite3", Compression: core.ArtifactCompressionNone,
		PayloadByteLength: int64(len(payload)), CreatedAt: time.Now().UTC().Truncate(time.Millisecond),
	}
	var encoded bytes.Buffer
	writeResult, err := core.WriteEnvelope(ctx, &encoded, manifest, bytes.NewReader(payload), core.EnvelopeWriteOptions{})
	if err != nil {
		return nil, err
	}
	manifest = writeResult.Manifest
	manifest.StoredByteLength = writeResult.StoredByteLength
	manifest.StoredSha256 = writeResult.StoredSha256
	envelope := encoded.Bytes()
	reader, writer := io.Pipe()
	started := make(chan struct{})
	release := make(chan struct{})
	writeErr := make(chan error, 1)
	go func() {
		_, err := writer.Write(envelope[:1])
		if err == nil {
			close(started)
			<-release
			_, err = writer.Write(envelope[1:])
		}
		if err == nil {
			err = writer.Close()
		} else {
			_ = writer.CloseWithError(err)
		}
		writeErr <- err
	}()
	publishErr := make(chan error, 1)
	var locator core.ArtifactLocator
	go func() {
		var err error
		locator, err = c.standalone.Artifacts.PutArtifact(ctx, manifest, reader)
		publishErr <- err
	}()
	select {
	case <-started:
	case err := <-publishErr:
		return nil, fmt.Errorf("artifact publish ended before staging gate: %w", err)
	case <-time.After(2 * time.Second):
		return nil, fmt.Errorf("artifact publish did not reach staging")
	}
	tmpDir := filepath.Join(c.storageRoot, "artifact-transport", "tmp")
	activeName := ""
	for attempt := 0; attempt < 100 && activeName == ""; attempt++ {
		entries, _ := os.ReadDir(tmpDir)
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), string(artifactID)+"-put-") {
				activeName = entry.Name()
				break
			}
		}
		if activeName == "" {
			time.Sleep(2 * time.Millisecond)
		}
	}
	if activeName == "" {
		close(release)
		return nil, fmt.Errorf("active artifact staging file was not observed")
	}
	orphanUUID, err := core.NewUUIDv7()
	if err != nil {
		close(release)
		return nil, err
	}
	orphanName := orphanUUID + "-put-orphan"
	orphanPath := filepath.Join(tmpDir, orphanName)
	if err := os.WriteFile(orphanPath, []byte{1}, 0o600); err != nil {
		close(release)
		return nil, err
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(orphanPath, old, old); err != nil {
		close(release)
		return nil, err
	}
	purged := purger.PurgeIncompleteArtifacts(time.Now().UnixMilli(), 3600000)
	activePreserved := false
	orphanPurged := true
	entries, _ := os.ReadDir(tmpDir)
	for _, entry := range entries {
		if entry.Name() == activeName {
			activePreserved = true
		}
		if entry.Name() == orphanName {
			orphanPurged = false
		}
	}
	close(release)
	if err := <-publishErr; err != nil {
		return nil, err
	}
	if err := <-writeErr; err != nil {
		return nil, err
	}
	verification, err := c.standalone.Artifacts.VerifyArtifact(ctx, locator, manifest)
	if err != nil {
		return nil, err
	}
	return map[string]any{"activePreserved": activePreserved, "orphanPurged": orphanPurged, "published": true, "purged": purged, "valid": verification.Verified}, nil
}

func executeSqlite2Operation(ctx context.Context, operation map[string]any, c *sqlite2Context) (any, error) {
	debug := os.Getenv("SQLITE2_DEBUG") == "1"
	if debug {
		fmt.Fprintf(os.Stderr, "sqlite2 op start %s\n", stringValue(operation["op"]))
	}
	value, err := executeSqlite2OperationInner(ctx, operation, c)
	if debug {
		fmt.Fprintf(os.Stderr, "sqlite2 op end %s err=%v\n", stringValue(operation["op"]), err)
	}
	return value, err
}

func executeSqlite2OperationInner(ctx context.Context, operation map[string]any, c *sqlite2Context) (any, error) {
	switch stringValue(operation["op"]) {
	case "provision":
		tenantID := c.tenantID
		if raw := stringValue(operation["tenantId"]); raw != "" {
			tenantID = core.TenantId(raw)
		}
		if err := c.provision(ctx, tenantID); err != nil {
			return nil, err
		}
		return map[string]any{"state": "active"}, nil

	case "insert":
		value := "mine"
		if raw, exists := operation["value"]; exists {
			value = stringValue(raw)
		}
		id := int64(1)
		if raw, exists := operation["id"]; exists {
			id = int64(intValue(raw))
		}
		var subject any
		if raw, exists := operation["subject"]; exists {
			subject = stringValue(raw)
		}
		err := c.withTenant(ctx, c.tenantID, func(db *sqlite.Database) error {
			_, err := db.Exec(ctx, "INSERT INTO items(id,tenant_key,subject,v) VALUES(?,?,?,?)", id, "local", subject, value)
			return err
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"inserted": true}, nil

	case "archive":
		tenantID := c.tenantID
		if raw := stringValue(operation["tenantId"]); raw != "" {
			tenantID = core.TenantId(raw)
		}
		tenantKey, err := c.tenantKeyFor(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		result, err := c.standalone.ArchiveTenant(ctx, tenantKey, controlplane.ArchiveOptions{
			Method: sqlite2BackupMethod(operation), KeyID: sqlite2KeyID(operation), ActorRef: "sqlite2-tck", Reason: "archive",
		}, "archive-"+string(tenantID))
		if err != nil {
			return nil, err
		}
		artifact := result.Artifact
		label := stringValue(operation["label"])
		if label == "" {
			label = "archive"
		}
		c.artifacts[label] = artifact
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
		selectedInventory := sqlite2Inventory()
		if stringValue(operation["inventory"]) == "types" {
			selectedInventory = sqlite2TypeInventory()
		} else if stringValue(operation["inventory"]) == "multi" {
			selectedInventory = sqlite2MultiInventory()
		}
		dataSubject := stringValue(operation["scope"]) == "data-subject"
		if tenant.Isolation == core.IsolationSQLiteQuery || dataSubject {
			options.Inventory = selectedInventory
		}
		if dataSubject {
			options.DataSubjectRef = stringValue(operation["dataSubjectRef"])
			options.SubjectColumns = map[string]string{"items": "subject"}
		}
		if stringValue(operation["compression"]) == "none" {
			options.Compression = core.ArtifactCompressionNone
		}
		idempotencyKey := "export-" + string(c.tenantID)
		if dataSubject {
			idempotencyKey += "-subject-" + options.DataSubjectRef
		}
		result, err := c.standalone.ExportTenant(ctx, tenantKey, options, idempotencyKey)
		if err != nil {
			return nil, err
		}
		artifact := result.Artifact
		label := stringValue(operation["label"])
		if label == "" {
			label = "export"
		}
		c.artifacts[label] = artifact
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
		if types, _ := operation["types"].(bool); types {
			result, err := c.rowsTyped(ctx, tenantID)
			if err != nil {
				return nil, err
			}
			return result, nil
		}
		result, err := c.rowsSimple(ctx, operation, tenantID)
		if err != nil {
			return nil, err
		}
		return result, nil

	case "force-tenant-active":
		tenantID := c.tenantID
		if raw := stringValue(operation["tenantId"]); raw != "" {
			tenantID = core.TenantId(raw)
		}
		tenant, err := c.tenantByID(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		if _, err := c.standalone.Store.CompareAndSwapTenant(ctx, tenant.TenantKey, tenant.RecordVersion, core.Transition{TargetState: string(core.TenantActive)}); err != nil {
			return nil, err
		}
		return map[string]any{"state": "active"}, nil

	case "download-grant":
		artifact, ok := c.artifacts["export"]
		if !ok {
			return nil, fmt.Errorf("export artifact is unavailable")
		}
		grantOptions := controlplane.DownloadGrantOptions{RequesterRef: "requester", MaxDownloads: 1}
		if raw := stringValue(operation["delivery"]); raw != "" {
			grantOptions.Delivery = core.DownloadGrantDelivery(raw)
		}
		grant, err := c.standalone.CreateDownloadGrant(ctx, artifact.ArtifactId, grantOptions, "download-grant-"+string(artifact.ArtifactId))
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
		options := controlplane.ErasureOptions{
			Scope: core.ErasureScopeTenant, Inventory: sqlite2Inventory(), ActorRef: "sqlite2-tck", Reason: "erase",
		}
		idempotencyKey := "erase-" + string(c.tenantID)
		if stringValue(operation["scope"]) == "data-subject" {
			options.Scope = core.ErasureScopeDataSubject
			options.DataSubjectRef = stringValue(operation["dataSubjectRef"])
			options.SubjectColumns = map[string]string{"items": "subject"}
			idempotencyKey += "-" + options.DataSubjectRef
		}
		result, err := c.standalone.RequestErasure(ctx, tenantKey, options, idempotencyKey)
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
		propagation := map[string]any{
			"primary":        sqlite2CopyPropagationState(result.Erasure.CopyPropagation, core.CopyClassPrimary),
			"exportArtifact": sqlite2CopyPropagationState(result.Erasure.CopyPropagation, core.CopyClassExportArtifact),
		}
		if proof, _ := operation["propagationProof"].(bool); proof {
			objectVersion := sqlite2CopyPropagationEntry(result.Erasure.CopyPropagation, core.CopyClassObjectVersion)
			propagation["objectVersion"] = objectVersion["state"]
			evidenceRef, _ := objectVersion["evidenceRef"].(string)
			propagation["objectVersionEvidence"] = strings.HasPrefix(evidenceRef, "legal-hold:")
			_, hasExpiry := objectVersion["retentionExceptionExpiresAt"]
			propagation["objectVersionRetentionExceptionExpires"] = hasExpiry
		}
		return map[string]any{
			"operation": string(result.Operation.State), "tenant": string(tenant.State), "erasure": string(result.Erasure.State),
			"propagation": propagation,
		}, nil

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
		idempotencyKey := "purge-" + string(c.tenantID)
		if key := stringValue(operation["key"]); key != "" {
			idempotencyKey += "-" + key
		}
		operation, err := c.standalone.PurgeTenantArtifacts(ctx, tenantKey, "sqlite2-tck", "purge", idempotencyKey, true)
		if err != nil {
			return nil, err
		}
		return map[string]any{"operation": string(operation.State)}, nil

	case "seed-query-shared":
		if err := c.seedQueryShared(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"seeded": true}, nil

	case "seed-query-multi-shadow":
		if err := c.seedQueryMultiShadow(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"seeded": true}, nil

	case "crash-recovery-probe":
		return c.crashLifecycleProbe(ctx, operation)

	case "multi-table-snapshot-proof":
		return c.multiTableSnapshotProof(ctx, operation)

	case "logical-manifest-proof":
		return c.logicalManifestProof(ctx, operation)

	case "live-handle-restore-proof":
		return c.liveHandleRestoreProof(ctx, operation)

	case "concurrent-staging-cleanup-proof":
		return c.concurrentStagingCleanupProof(ctx)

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

	case "seed-query-types":
		if err := c.seedQueryTypes(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"seeded": true}, nil

	case "artifact-byte-scan":
		label := stringValue(operation["artifact"])
		if label == "" {
			label = "export"
		}
		artifact, ok := c.artifacts[label]
		if !ok {
			return nil, fmt.Errorf("artifact label %q is unavailable", label)
		}
		payload, err := c.decodeArtifactPayload(ctx, artifact)
		if err != nil {
			return nil, err
		}
		return map[string]any{"contains": bytes.Contains(payload, []byte(stringValue(operation["text"])))}, nil

	case "logical-csv-proof":
		label := stringValue(operation["artifact"])
		if label == "" {
			label = "export"
		}
		artifact, ok := c.artifacts[label]
		if !ok {
			return nil, fmt.Errorf("artifact label %q is unavailable", label)
		}
		payload, err := c.decodeArtifactPayload(ctx, artifact)
		if err != nil {
			return nil, err
		}
		if _, err := core.ValidateTDBTAR1(bytes.NewReader(payload)); err != nil {
			return nil, err
		}
		reader := tar.NewReader(bytes.NewReader(payload))
		var csvBytes []byte
		for {
			header, err := reader.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, err
			}
			if header.Name == "tables/000001.csv" {
				csvBytes, err = io.ReadAll(reader)
				if err != nil {
					return nil, err
				}
				break
			}
		}
		if csvBytes == nil {
			return nil, fmt.Errorf("logical CSV member missing")
		}
		tenant, err := c.tenantByID(ctx, c.tenantID)
		if err != nil {
			return nil, err
		}
		csv := strings.ReplaceAll(string(csvBytes), string(tenant.TenantKey), "<tenant-key>")
		csv = strings.ReplaceAll(csv, "\r\n", "\n")
		return map[string]any{"csv": csv}, nil

	case "inspect-artifact-encryption":
		label := stringValue(operation["artifact"])
		if label == "" {
			label = "export"
		}
		artifact, ok := c.artifacts[label]
		if !ok {
			return nil, fmt.Errorf("artifact label %q is unavailable", label)
		}
		manifest, stream, err := c.standalone.Artifacts.GetArtifact(ctx, artifact.Locator)
		if err != nil {
			return nil, err
		}
		_ = stream.Close()
		encrypted := manifest.Encryption != nil
		var keyID any
		tdkw1 := false
		if encrypted {
			keyID = manifest.Encryption.KeyId
			wrapped, decodeErr := base64.RawURLEncoding.DecodeString(manifest.Encryption.WrappedDataKey)
			if decodeErr != nil {
				wrapped, decodeErr = base64.URLEncoding.DecodeString(manifest.Encryption.WrappedDataKey)
			}
			if decodeErr == nil && len(wrapped) >= 5 {
				tdkw1 = string(wrapped[:5]) == "TDKW1"
			}
		}
		return map[string]any{"encrypted": encrypted, "keyId": keyID, "tdkw1": tdkw1}, nil

	case "restore":
		label := stringValue(operation["artifact"])
		if label == "" {
			label = "archive"
		}
		tenantID := c.tenantID
		if raw := stringValue(operation["tenantId"]); raw != "" {
			tenantID = core.TenantId(raw)
		}
		kind := core.RestoreKind(stringValue(operation["kind"]))
		artifact, ok := c.artifacts[label]
		if !ok {
			return nil, fmt.Errorf("artifact label %q is unavailable", label)
		}
		result, err := c.restore(ctx, label, kind, tenantID, "matrix-"+string(kind)+"-"+string(artifact.ArtifactId)+"-"+string(tenantID))
		if err != nil {
			return nil, err
		}
		return c.restoreOutput(ctx, result, tenantID)

	case "shard-check":
		tenantID := c.tenantID
		if raw := stringValue(operation["tenantId"]); raw != "" {
			tenantID = core.TenantId(raw)
		}
		tenant, err := c.tenantByID(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		computed, err := core.ComputeVirtualShard(tenantID, 1024)
		if err != nil {
			return nil, err
		}
		var shardID any
		shardMatches := false
		if tenant.ShardId != nil {
			shardID = *tenant.ShardId
			shardMatches = *tenant.ShardId == computed
		}
		return map[string]any{"shardMatches": shardMatches, "shardId": shardID}, nil

	case "download-partial":
		count, err := c.downloadPartial(ctx, operation)
		if err != nil {
			return nil, err
		}
		return map[string]any{"count": count}, nil

	case "attach-legal-hold":
		if err := c.attachLegalHold(ctx, operation); err != nil {
			return nil, err
		}
		return map[string]any{"attached": true}, nil

	case "expire-legal-hold":
		if err := c.expireLegalHold(ctx, operation); err != nil {
			return nil, err
		}
		return map[string]any{"expired": true}, nil

	case "seed-artifact-page":
		count, err := c.seedArtifactPage(ctx, operation)
		if err != nil {
			return nil, err
		}
		return map[string]any{"seeded": count}, nil

	case "purged-artifact-count":
		count, err := c.purgedArtifactCount(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{"count": count}, nil

	case "simulate-delete-crash":
		if err := c.simulateDeleteCrash(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"simulated": true}, nil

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

	c := &sqlite2Context{
		standalone: standalone, tenantID: core.TenantId(stringValue(vector.Setup["tenantId"])), storageRoot: storageRoot,
		artifacts: make(map[string]core.ArtifactRecord), audit: audit, legalHolds: make(map[string]string),
	}
	if c.tenantID == "" {
		c.tenantID = "sqlite2-tck-tenant"
	}
	defer func() {
		if c.standalone != nil {
			_ = c.standalone.Close(context.Background())
		}
	}()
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
