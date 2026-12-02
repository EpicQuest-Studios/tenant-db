package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"

	"github.com/EpicQuest-Studios/tenant-db/go/controlplane"
	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
)

const crossSchemaSQL = "CREATE TABLE cross_items(id INTEGER, name TEXT NOT NULL, payload BLOB, PRIMARY KEY(id));"

type exchangeEvidence struct {
	SchemaVersion         int    `json:"schemaVersion"`
	Language              string `json:"language"`
	Mode                  string `json:"mode"`
	StorageRoot           string `json:"storageRoot"`
	RegistryPath          string `json:"registryPath"`
	TenantID              string `json:"tenantId"`
	TenantKey             string `json:"tenantKey"`
	DatabaseID            string `json:"databaseId"`
	DatabasePath          string `json:"databasePath"`
	ShardID               uint32 `json:"shardId"`
	NamespaceID           string `json:"namespaceId"`
	Isolation             string `json:"isolation"`
	LifecycleGeneration   string `json:"lifecycleGeneration"`
	SchemaUnitID          string `json:"schemaUnitId"`
	TargetSchemaVersion   string `json:"targetSchemaVersion"`
	AppliedSchemaVersion  string `json:"appliedSchemaVersion,omitempty"`
	SchemaState           string `json:"schemaState"`
	SchemaFingerprint     string `json:"schemaFingerprint"`
	VerifyOutcome         string `json:"verifyOutcome,omitempty"`
	VerifyDifferenceCount *int   `json:"verifyDifferenceCount,omitempty"`
	VerifyFingerprint     string `json:"verifyFingerprint,omitempty"`
}

type exchangeOptions struct {
	mode       string
	root       string
	tenantID   string
	tenantKey  string
	namespace  string
	instanceID string
	out        string
}

func main() {
	if err := run(os.Args); err != nil {
		fmt.Fprintf(os.Stderr, "sqliteexchange: %v\n", err)
		os.Exit(1)
	}
}

func run(argv []string) error {
	if len(argv) < 2 {
		return errors.New("usage: sqliteexchange provision|verify -root DIR [-tenant-id ID | -tenant-key KEY] [-namespace crosslang] [-instance cross-instance] [-out FILE]")
	}
	opts, err := parseFlags(argv[1], argv[2:])
	if err != nil {
		return err
	}
	ctx := context.Background()
	switch opts.mode {
	case "provision":
		return provision(ctx, opts)
	case "verify":
		return verify(ctx, opts)
	default:
		return fmt.Errorf("unsupported mode %q", opts.mode)
	}
}

func parseFlags(mode string, args []string) (exchangeOptions, error) {
	fs := flag.NewFlagSet("sqliteexchange "+mode, flag.ContinueOnError)
	opts := exchangeOptions{mode: mode}
	fs.StringVar(&opts.root, "root", "", "storage root")
	fs.StringVar(&opts.tenantID, "tenant-id", "", "tenant id")
	fs.StringVar(&opts.tenantKey, "tenant-key", "", "tenant key")
	fs.StringVar(&opts.namespace, "namespace", "crosslang", "registry namespace")
	fs.StringVar(&opts.instanceID, "instance", "cross-instance", "standalone instance id")
	fs.StringVar(&opts.out, "out", "", "evidence JSON output path; stdout when empty")
	if err := fs.Parse(args); err != nil {
		return opts, err
	}
	if opts.root == "" {
		return opts, fmt.Errorf("-root is required")
	}
	return opts, nil
}

func openStandalone(ctx context.Context, opts exchangeOptions) (*controlplane.Standalone, error) {
	return controlplane.OpenStandalone(ctx, controlplane.StandaloneConfig{
		StorageRoot: opts.root, InstanceID: core.InstanceId(opts.instanceID), NamespaceID: opts.namespace,
	})
}

func provision(ctx context.Context, opts exchangeOptions) error {
	if opts.tenantID == "" {
		return fmt.Errorf("-tenant-id is required in provision mode")
	}
	standalone, err := openStandalone(ctx, opts)
	if err != nil {
		return err
	}
	provisioned, err := standalone.ProvisionTenant(ctx, controlplane.ProvisionRequest{
		TenantID: core.TenantId(opts.tenantID), TargetSchemaVersion: 1, DesiredSchemaSQL: crossSchemaSQL,
		IdempotencyKey: "sqlite-exchange-" + opts.tenantID, ActorRef: "sqlite-exchange", Reason: "cross-language artifact exchange",
	})
	if err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	evidence, err := collectEvidence(ctx, standalone, opts, "provision", provisioned.Tenant.TenantKey, nil)
	closeErr := standalone.Close(ctx)
	if err != nil {
		return errors.Join(err, closeErr)
	}
	if closeErr != nil {
		return closeErr
	}
	return emitEvidence(opts.out, evidence)
}

func verify(ctx context.Context, opts exchangeOptions) error {
	if opts.tenantKey == "" {
		return fmt.Errorf("-tenant-key is required in verify mode")
	}
	standalone, err := openStandalone(ctx, opts)
	if err != nil {
		return err
	}
	tenantKey := core.TenantKey(opts.tenantKey)
	if err := tenantKey.Validate(); err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	tenant, err := standalone.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return errors.Join(err, standalone.Close(ctx))
	}
	db, err := standalone.OpenTenantDatabase(ctx, tenantKey)
	if err != nil {
		return errors.Join(fmt.Errorf("open through Go control plane: %w", err), standalone.Close(ctx))
	}
	if err := db.Close(); err != nil {
		return errors.Join(fmt.Errorf("release verified Go handle: %w", err), standalone.Close(ctx))
	}
	verification, err := standalone.ReconcileTenantSchema(ctx, tenantKey, crossSchemaSQL, controlplane.ReconcileTenantSchemaOptions{VerifyOnly: true})
	if err != nil {
		return errors.Join(fmt.Errorf("verify-only schema reconciliation in Go: %w", err), standalone.Close(ctx))
	}
	if verification == nil {
		return errors.Join(errors.New("verify-only schema reconciliation returned no result"), standalone.Close(ctx))
	}
	if verification.Outcome != "verified" || verification.DifferenceCount != 0 {
		err := fmt.Errorf("verify-only reconciliation outcome=%q differences=%d, want verified/0", verification.Outcome, verification.DifferenceCount)
		return errors.Join(err, standalone.Close(ctx))
	}
	evidence, err := collectEvidence(ctx, standalone, opts, "verify", tenant.TenantKey, verification)
	closeErr := standalone.Close(ctx)
	if err != nil {
		return errors.Join(err, closeErr)
	}
	if closeErr != nil {
		return closeErr
	}
	return emitEvidence(opts.out, evidence)
}

func collectEvidence(ctx context.Context, standalone *controlplane.Standalone, opts exchangeOptions, mode string, tenantKey core.TenantKey, verification *sqlite.SchemaReconcileResult) (*exchangeEvidence, error) {
	tenant, err := standalone.Store.GetTenantByKey(ctx, tenantKey)
	if err != nil {
		return nil, err
	}
	if tenant.TenantId == nil || tenant.DatabaseId == nil || tenant.ShardId == nil || tenant.SchemaUnitId == nil {
		return nil, fmt.Errorf("tenant registry record is incomplete for cross-language exchange")
	}
	if tenant.State != core.TenantActive || tenant.Isolation != core.IsolationSQLiteDatabase {
		return nil, fmt.Errorf("tenant registry state=%q isolation=%q, want active/sqlite-database", tenant.State, tenant.Isolation)
	}
	placement, err := standalone.Store.ResolvePlacement(ctx, *tenant.DatabaseId)
	if err != nil {
		return nil, err
	}
	if placement.State != core.PlacementActive || placement.OwnerInstanceId != core.InstanceId(opts.instanceID) || placement.TenantKey == nil || *placement.TenantKey != tenantKey {
		return nil, fmt.Errorf("placement evidence does not describe an active local owner for the tenant")
	}
	unit, err := standalone.Store.GetSchemaUnit(ctx, *tenant.SchemaUnitId)
	if err != nil {
		return nil, err
	}
	if unit.State != core.SchemaUnitCurrent || unit.SchemaFingerprint == nil || unit.AppliedSchemaVersion == nil {
		return nil, fmt.Errorf("schema unit registry evidence is incomplete: state=%q", unit.State)
	}
	if err := unit.SchemaFingerprint.Validate(); err != nil {
		return nil, err
	}
	path, err := sqlite.CanonicalDatabasePath(opts.root, *tenant.ShardId, *tenant.DatabaseId)
	if err != nil {
		return nil, err
	}
	identity, schemaState, err := readEmbeddedMetadata(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("read embedded SQLite metadata: %w", err)
	}
	if err := validateEmbeddedIdentity(identity, tenant, placement, opts.namespace); err != nil {
		return nil, err
	}
	if schemaState.SchemaUnitID != *tenant.SchemaUnitId || schemaState.State != "current" || schemaState.SchemaFingerprint == nil ||
		*schemaState.SchemaFingerprint != *unit.SchemaFingerprint || schemaState.AppliedSchemaVersion == nil ||
		*schemaState.AppliedSchemaVersion != unit.TargetSchemaVersion {
		return nil, fmt.Errorf("embedded schema state does not match current registry schema-unit evidence")
	}
	evidence := &exchangeEvidence{
		SchemaVersion: 1, Language: "go", Mode: mode, StorageRoot: opts.root,
		RegistryPath: filepath.Join(opts.root, "controlplane", "registry.db"),
		TenantID:     string(*tenant.TenantId), TenantKey: string(tenantKey), DatabaseID: string(*tenant.DatabaseId), DatabasePath: path,
		ShardID: *tenant.ShardId, NamespaceID: identity.NamespaceID, Isolation: string(identity.Isolation),
		LifecycleGeneration: strconv.FormatInt(identity.LifecycleGeneration, 10), SchemaUnitID: string(*tenant.SchemaUnitId),
		TargetSchemaVersion:  strconv.FormatInt(schemaState.TargetSchemaVersion, 10),
		AppliedSchemaVersion: strconv.FormatInt(*schemaState.AppliedSchemaVersion, 10),
		SchemaState:          schemaState.State, SchemaFingerprint: string(*schemaState.SchemaFingerprint),
	}
	if verification != nil {
		evidence.VerifyOutcome = verification.Outcome
		differenceCount := verification.DifferenceCount
		evidence.VerifyDifferenceCount = &differenceCount
		evidence.VerifyFingerprint = string(verification.SchemaFingerprint)
		if verification.SchemaFingerprint != *schemaState.SchemaFingerprint {
			return nil, fmt.Errorf("verify-only desired fingerprint %q does not match embedded fingerprint %q", verification.SchemaFingerprint, *schemaState.SchemaFingerprint)
		}
	}
	return evidence, nil
}

func validateEmbeddedIdentity(identity sqlite.IdentityMetadata, tenant *core.TenantRecord, placement *core.PlacementRecord, namespace string) error {
	if identity.NamespaceID != namespace || identity.DatabaseID != *tenant.DatabaseId || identity.ShardID != *tenant.ShardId ||
		identity.TenantKey == nil || *identity.TenantKey != tenant.TenantKey || identity.Isolation != core.IsolationSQLiteDatabase ||
		identity.LifecycleGeneration != tenant.LifecycleGeneration || identity.MetadataVersion != sqlite.TenantDBMetadataVersion {
		return fmt.Errorf("embedded SQLite identity does not match registry tenant/placement identity")
	}
	if placement.DatabaseId != identity.DatabaseID || placement.ShardId != int(identity.ShardID) {
		return fmt.Errorf("embedded SQLite identity does not match placement shard/database identity")
	}
	return nil
}

func readEmbeddedMetadata(ctx context.Context, path string) (sqlite.IdentityMetadata, sqlite.SchemaStateMetadata, error) {
	db, err := sql.Open(sqlite.DriverName, (&url.URL{Scheme: "file", Path: path}).String())
	if err != nil {
		return sqlite.IdentityMetadata{}, sqlite.SchemaStateMetadata{}, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return sqlite.IdentityMetadata{}, sqlite.SchemaStateMetadata{}, err
	}
	identity, identityErr := sqlite.ReadIdentityMetadata(ctx, conn)
	state, stateErr := sqlite.ReadSchemaStateMetadata(ctx, conn)
	connErr := conn.Close()
	dbErr := db.Close()
	return identity, state, errors.Join(identityErr, stateErr, connErr, dbErr)
}

func emitEvidence(path string, evidence *exchangeEvidence) error {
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
