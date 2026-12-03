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
	"sort"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
)

type QueryRestoreConflictPolicy string

const (
	RestoreFailOnExisting         QueryRestoreConflictPolicy = "fail-on-existing"
	RestoreReplaceAfterQuiescence QueryRestoreConflictPolicy = "replace-tenant-after-quiescence"
	RestoreImportAsNewTenant      QueryRestoreConflictPolicy = "import-as-new-tenant"
)

type QueryRestoreOptions struct {
	Policy            QueryRestoreConflictPolicy
	Kind              core.RestoreKind
	TargetTenantState core.TenantLifecycleState
	Inventory         core.TenantDataInventory
	TargetTenantID    core.TenantId
	TargetTenantKey   core.TenantKey
	KeyProvider       core.KeyProvider
	DataKey           []byte
	TempDir           string
	MaxPayloadBytes   int64
}

type QueryRestoreResult struct {
	SourceTenantKey   core.TenantKey
	TargetTenantKey   core.TenantKey
	RowsRestored      int64
	Policy            QueryRestoreConflictPolicy
	Kind              core.RestoreKind
	TargetTenantState core.TenantLifecycleState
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

func logicalTableName(schema, table string) string { return schema + "." + table }

func normalizedInventoryTable(defaultSchema, name string) (schema, table, logical string, err error) {
	schema, table, err = splitInventoryTable(defaultSchema, name)
	if err != nil {
		return "", "", "", err
	}
	return schema, table, logicalTableName(schema, table), nil
}

type restoreTablePlan struct {
	Bundle       copyBundleTable
	Inventory    core.TenantDataInventoryTable
	Schema       string
	Table        string
	Logical      string
	TenantColumn string
	ExportOrder  int
}

type restoreForeignKey struct {
	ChildLogical  string
	ParentLogical string
	ChildSchema   string
	ChildTable    string
	ParentSchema  string
	ParentTable   string
	ChildColumns  []string
	ParentColumns []string
}

func foreignKeyKey(childLogical, parentLogical string, childColumns, parentColumns []string) string {
	return childLogical + "\x00" + parentLogical + "\x00" + strings.Join(childColumns, "\x01") + "\x00" + strings.Join(parentColumns, "\x01")
}

func (fk restoreForeignKey) key() string {
	return foreignKeyKey(fk.ChildLogical, fk.ParentLogical, fk.ChildColumns, fk.ParentColumns)
}

type restorePlan struct {
	Tables       map[string]*restoreTablePlan
	InsertOrder  []*restoreTablePlan
	DeleteOrder  []*restoreTablePlan
	ForeignKeys  []restoreForeignKey
	InventoryVer string
}

func stringListValue(value any) []string {
	switch typed := value.(type) {
	case string:
		if typed != "" {
			return []string{typed}
		}
	case []string:
		return append([]string(nil), typed...)
	case []any:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			text, ok := item.(string)
			if !ok || text == "" {
				return nil
			}
			out = append(out, text)
		}
		return out
	}
	return nil
}

func firstStringList(object core.JSONObject, names ...string) []string {
	for _, name := range names {
		if value, ok := object[name]; ok {
			if list := stringListValue(value); len(list) != 0 {
				return list
			}
		}
	}
	return nil
}

func firstString(object core.JSONObject, names ...string) string {
	for _, name := range names {
		if value, ok := object[name].(string); ok && value != "" {
			return value
		}
	}
	return ""
}

func parseInventoryForeignKeys(inventory []core.TenantDataInventoryTable) ([]restoreForeignKey, error) {
	out := []restoreForeignKey{}
	for _, inv := range inventory {
		childSchema, childTable, childLogical, err := normalizedInventoryTable("public", inv.Table)
		if err != nil {
			return nil, err
		}
		for _, object := range inv.ForeignKeys {
			parentName := firstString(object, "table", "references", "referencedTable", "parentTable", "targetTable")
			childColumns := firstStringList(object, "from", "columns", "childColumns", "column")
			parentColumns := firstStringList(object, "to", "referencedColumns", "targetColumns", "parentColumns")
			if parentName == "" || len(childColumns) == 0 || len(parentColumns) == 0 || len(childColumns) != len(parentColumns) {
				return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, "postgres.restore.inventory", "inventory foreign key entry is incomplete", false)
			}
			parentSchema, parentTable, parentLogical, err := normalizedInventoryTable("public", parentName)
			if err != nil {
				return nil, err
			}
			out = append(out, restoreForeignKey{
				ChildLogical: childLogical, ParentLogical: parentLogical,
				ChildSchema: childSchema, ChildTable: childTable, ParentSchema: parentSchema, ParentTable: parentTable,
				ChildColumns: childColumns, ParentColumns: parentColumns,
			})
		}
	}
	return out, nil
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

type catalogForeignKey struct {
	ChildLogical  string
	ParentLogical string
	Key           string
}

func postgresForeignKeys(ctx context.Context, tx pgx.Tx) ([]catalogForeignKey, error) {
	rows, err := tx.Query(ctx, `SELECT ns.nspname, cls.relname, refns.nspname, refcls.relname,
		array_agg(ca.attname ORDER BY keys.ord)::text[], array_agg(ra.attname ORDER BY keys.ord)::text[]
		FROM pg_constraint con
		JOIN pg_class cls ON cls.oid = con.conrelid
		JOIN pg_namespace ns ON ns.oid = cls.relnamespace
		JOIN pg_class refcls ON refcls.oid = con.confrelid
		JOIN pg_namespace refns ON refns.oid = refcls.relnamespace
		JOIN LATERAL unnest(con.conkey, con.confkey) WITH ORDINALITY AS keys(attnum,refattnum,ord) ON true
		JOIN pg_attribute ca ON ca.attrelid = con.conrelid AND ca.attnum = keys.attnum
		JOIN pg_attribute ra ON ra.attrelid = con.confrelid AND ra.attnum = keys.refattnum
		WHERE con.contype = 'f'
		GROUP BY con.oid, ns.nspname, cls.relname, refns.nspname, refcls.relname`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []catalogForeignKey{}
	for rows.Next() {
		var childSchema, childTable, parentSchema, parentTable string
		var childColumns, parentColumns []string
		if err := rows.Scan(&childSchema, &childTable, &parentSchema, &parentTable, &childColumns, &parentColumns); err != nil {
			return nil, err
		}
		child := logicalTableName(childSchema, childTable)
		parent := logicalTableName(parentSchema, parentTable)
		out = append(out, catalogForeignKey{ChildLogical: child, ParentLogical: parent, Key: foreignKeyKey(child, parent, childColumns, parentColumns)})
	}
	return out, rows.Err()
}

func dependencyOrders(tables map[string]*restoreTablePlan, fks []restoreForeignKey) ([]*restoreTablePlan, []*restoreTablePlan, error) {
	indegree := map[string]int{}
	children := map[string][]string{}
	for logical := range tables {
		indegree[logical] = 0
	}
	for _, fk := range fks {
		if tables[fk.ChildLogical] == nil || tables[fk.ParentLogical] == nil || fk.ChildLogical == fk.ParentLogical {
			continue
		}
		indegree[fk.ChildLogical]++
		children[fk.ParentLogical] = append(children[fk.ParentLogical], fk.ChildLogical)
	}
	remaining := map[string]bool{}
	for logical := range tables {
		remaining[logical] = true
	}
	ordered := []*restoreTablePlan{}
	for len(ordered) < len(tables) {
		candidates := []string{}
		for logical := range remaining {
			if indegree[logical] == 0 {
				candidates = append(candidates, logical)
			}
		}
		if len(candidates) == 0 {
			return nil, nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, "postgres.restore.inventory", "inventory foreign-key dependencies are cyclic and cannot be ordered safely", false)
		}
		sort.Slice(candidates, func(i, j int) bool {
			a, b := tables[candidates[i]], tables[candidates[j]]
			if a.ExportOrder != b.ExportOrder {
				return a.ExportOrder < b.ExportOrder
			}
			return a.Logical < b.Logical
		})
		logical := candidates[0]
		delete(remaining, logical)
		ordered = append(ordered, tables[logical])
		for _, child := range children[logical] {
			indegree[child]--
		}
	}
	reverse := make([]*restoreTablePlan, 0, len(ordered))
	for i := len(ordered) - 1; i >= 0; i-- {
		reverse = append(reverse, ordered[i])
	}
	return ordered, reverse, nil
}

func validateCopyBundleAgainstInventory(ctx context.Context, cp *ControlPlane, inventory core.TenantDataInventory, bundle copyBundleManifest) (*restorePlan, error) {
	op := "postgres.restore.inventory"
	inventoryTables, _, err := exportInventoryTables(inventory)
	if err != nil {
		return nil, err
	}
	if len(inventoryTables) != len(bundle.Tables) {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact table set is incomplete for the declared tenant inventory", false)
	}
	plan := &restorePlan{Tables: map[string]*restoreTablePlan{}, InventoryVer: inventory.InventoryVersion}
	inventoryByLogical := map[string]core.TenantDataInventoryTable{}
	for _, inv := range inventoryTables {
		schema, table, logical, err := normalizedInventoryTable("public", inv.Table)
		if err != nil {
			return nil, err
		}
		if _, duplicate := inventoryByLogical[logical]; duplicate {
			return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "tenant inventory contains duplicate tables", false)
		}
		inventoryByLogical[logical] = inv
		_ = schema
		_ = table
	}
	for _, artifactTable := range bundle.Tables {
		schema, table, logical, err := normalizedInventoryTable("public", artifactTable.Schema+"."+artifactTable.Table)
		if err != nil {
			return nil, err
		}
		inv, ok := inventoryByLogical[logical]
		if !ok {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact contains a table outside the declared tenant inventory", false)
		}
		if inv.TenantKeyColumn != artifactTable.TenantKeyColumn {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact tenant key column does not match inventory", false)
		}
		if _, duplicate := plan.Tables[logical]; duplicate {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact contains duplicate table entries", false)
		}
		plan.Tables[logical] = &restoreTablePlan{Bundle: artifactTable, Inventory: inv, Schema: schema, Table: table, Logical: logical, TenantColumn: inv.TenantKeyColumn, ExportOrder: inv.ExportOrder}
	}
	if len(plan.Tables) != len(inventoryByLogical) {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact omits a table required by the declared tenant inventory", false)
	}
	fks, err := parseInventoryForeignKeys(inventoryTables)
	if err != nil {
		return nil, err
	}
	for _, fk := range fks {
		if inventoryByLogical[fk.ParentLogical].Table == "" {
			return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "inventory foreign key references a table outside the inventory", false)
		}
	}
	plan.ForeignKeys = fks
	tx, err := cp.cluster.control.pool.Begin(ctx)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	defer tx.Rollback(context.Background())
	for _, table := range plan.Tables {
		columns, err := postgresTableColumns(ctx, tx, table.Schema, table.Table)
		if err != nil {
			return nil, classifyPGError(op, err)
		}
		if !equalStrings(columns, table.Bundle.Columns) {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact column set is incompatible with the target schema", false)
		}
		var tenantType *string
		if err := tx.QueryRow(ctx, `SELECT a.atttypid::regtype::text FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid WHERE n.nspname=$1 AND c.relname=$2 AND a.attname=$3 AND NOT a.attisdropped`, table.Schema, table.Table, table.TenantColumn).Scan(&tenantType); err != nil {
			return nil, classifyPGError(op, err)
		}
		if tenantType == nil || *tenantType != "uuid" {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "inventory tenant key column is absent or is not uuid", false)
		}
	}
	catalogFKs, err := postgresForeignKeys(ctx, tx)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	declared := map[string]int{}
	for _, fk := range fks {
		declared[fk.key()]++
	}
	catalog := map[string]int{}
	for _, fk := range catalogFKs {
		if plan.Tables[fk.ChildLogical] != nil {
			catalog[fk.Key]++
		}
	}
	for key, count := range declared {
		if catalog[key] != count {
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "inventory foreign key declaration does not match the target schema", false)
		}
	}
	for key, count := range catalog {
		if declared[key] != count {
			return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "target schema contains an undeclared inventory foreign-key dependency", false)
		}
	}
	plan.InsertOrder, plan.DeleteOrder, err = dependencyOrders(plan.Tables, fks)
	if err != nil {
		return nil, err
	}
	return plan, nil
}

func queryRestoreTargetKey(bundle copyBundleManifest, options QueryRestoreOptions) (core.TenantKey, error) {
	targetKey := bundle.TenantKey
	if options.TargetTenantKey != "" {
		if err := options.TargetTenantKey.Validate(); err != nil {
			return "", err
		}
		targetKey = options.TargetTenantKey
	}
	return targetKey, nil
}

func prevalidateQueryRestoreTarget(ctx context.Context, cp *ControlPlane, bundle copyBundleManifest, options QueryRestoreOptions) error {
	op := "postgres.restore.lifecycle"
	if options.Policy == RestoreImportAsNewTenant {
		if options.TargetTenantID == "" {
			return fmt.Errorf("target tenant ID is required for import-as-new-tenant")
		}
		if err := options.TargetTenantID.Validate(); err != nil {
			return err
		}
		if _, err := cp.ResolveTenantKey(ctx, options.TargetTenantID); err == nil {
			return core.NewError(core.ErrorCodeTenantStateConflict, op, "target tenant identity already exists", false)
		} else if !core.IsCode(err, core.ErrorCodeTenantNotFound) {
			return err
		}
		return nil
	}
	targetKey, err := queryRestoreTargetKey(bundle, options)
	if err != nil {
		return err
	}
	var stateText string
	err = cp.cluster.control.pool.QueryRow(ctx, `SELECT state FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid`, string(targetKey)).Scan(&stateText)
	if err != nil {
		if err == pgx.ErrNoRows {
			return core.NewError(core.ErrorCodeTenantNotFound, op, "target tenant lifecycle row does not exist", false)
		}
		return classifyPGError(op, err)
	}
	if !lifecycleTransitionAllowed(core.TenantLifecycleState(stateText), core.TenantRestoring) {
		return lifecycleStateError(op, core.TenantLifecycleState(stateText))
	}
	return nil
}

func createStagingAndLoad(ctx context.Context, cp *ControlPlane, plan *restorePlan, files map[string]string, staging string) (int64, error) {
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
	for _, tablePlan := range plan.InsertOrder {
		table := tablePlan.Bundle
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

func validateStagedTenantKeys(ctx context.Context, cp *ControlPlane, plan *restorePlan, staging string, source core.TenantKey) error {
	op := "postgres.restore.stage.validate"
	for _, table := range plan.InsertOrder {
		stageQ, _ := QuoteQualifiedIdentifier(staging, table.Table)
		var invalid int64
		if err := cp.cluster.control.pool.QueryRow(ctx, "SELECT count(*) FROM "+stageQ+" WHERE "+mustQuote(table.TenantColumn)+" IS NULL OR "+mustQuote(table.TenantColumn)+" <> $1::uuid", string(source)).Scan(&invalid); err != nil {
			return classifyPGError(op, err)
		}
		if invalid != 0 {
			return core.NewError(core.ErrorCodeArtifactCorrupt, op, "staged artifact rows do not belong to the authenticated tenant key", false)
		}
	}
	return nil
}

func restoreRowsForTable(ctx context.Context, tx pgx.Tx, table *restoreTablePlan, key core.TenantKey) (int64, error) {
	q, _ := QuoteQualifiedIdentifier(table.Schema, table.Table)
	var n int64
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+q+" WHERE "+mustQuote(table.TenantColumn)+"=$1::uuid", string(key)).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

func validateForeignKeyCompletion(ctx context.Context, tx pgx.Tx, plan *restorePlan, targetKey core.TenantKey) error {
	op := "postgres.restore.fk.validate"
	for _, fk := range plan.ForeignKeys {
		child := plan.Tables[fk.ChildLogical]
		if child == nil {
			continue
		}
		childQ, _ := QuoteQualifiedIdentifier(fk.ChildSchema, fk.ChildTable)
		parentQ, _ := QuoteQualifiedIdentifier(fk.ParentSchema, fk.ParentTable)
		nonNull := make([]string, 0, len(fk.ChildColumns))
		join := make([]string, 0, len(fk.ChildColumns))
		for i := range fk.ChildColumns {
			cc := mustQuote(fk.ChildColumns[i])
			pc := mustQuote(fk.ParentColumns[i])
			nonNull = append(nonNull, "c."+cc+" IS NOT NULL")
			join = append(join, "p."+pc+" = c."+cc)
		}
		parentFilter := ""
		if parent := plan.Tables[fk.ParentLogical]; parent != nil {
			parentFilter = " AND p." + mustQuote(parent.TenantColumn) + " = $1::uuid"
		}
		sql := "SELECT count(*) FROM " + childQ + " c WHERE c." + mustQuote(child.TenantColumn) + "=$1::uuid AND " + strings.Join(nonNull, " AND ") + " AND NOT EXISTS (SELECT 1 FROM " + parentQ + " p WHERE " + strings.Join(join, " AND ") + parentFilter + ")"
		var orphans int64
		if err := tx.QueryRow(ctx, sql, string(targetKey)).Scan(&orphans); err != nil {
			return classifyPGError(op, err)
		}
		if orphans != 0 {
			return core.NewError(core.ErrorCodeRestoreFailed, op, "foreign-key completion validation failed", false)
		}
	}
	return nil
}

func repairRestoredSequences(ctx context.Context, tx pgx.Tx, plan *restorePlan) error {
	op := "postgres.restore.sequence"
	for _, table := range plan.InsertOrder {
		for _, column := range table.Bundle.Columns {
			var sequence *string
			if err := tx.QueryRow(ctx, `SELECT pg_get_serial_sequence(format('%I.%I', $1::text, $2::text), $3::text)`, table.Schema, table.Table, column).Scan(&sequence); err != nil {
				return classifyPGError(op, err)
			}
			if sequence == nil || *sequence == "" {
				continue
			}
			targetQ, _ := QuoteQualifiedIdentifier(table.Schema, table.Table)
			if _, err := tx.Exec(ctx, "SELECT setval($1::regclass, (COALESCE((SELECT max("+mustQuote(column)+") FROM "+targetQ+"),0)+1)::bigint, false)", *sequence); err != nil {
				return classifyPGError(op, err)
			}
		}
	}
	return nil
}

func publishRestoredRows(ctx context.Context, cp *ControlPlane, bundle copyBundleManifest, plan *restorePlan, staging string, options QueryRestoreOptions) (core.TenantKey, error) {
	op := "postgres.restore.publish"
	targetKey, err := queryRestoreTargetKey(bundle, options)
	if err != nil {
		return "", err
	}
	tx, err := cp.cluster.control.pool.Begin(ctx)
	if err != nil {
		return "", classifyPGError(op, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if _, err := tx.Exec(ctx, "SET CONSTRAINTS ALL DEFERRED"); err != nil {
		return "", classifyPGError(op, err)
	}
	if options.Policy != RestoreImportAsNewTenant {
		lockKey, err := LifecycleAdvisoryLockKey(targetKey)
		if err != nil {
			return "", err
		}
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1::bigint)", lockKey); err != nil {
			return "", classifyPGError(op, err)
		}
		var stateText string
		var version int64
		if err := tx.QueryRow(ctx, `SELECT state, record_version FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid FOR UPDATE`, string(targetKey)).Scan(&stateText, &version); err != nil {
			if err == pgx.ErrNoRows {
				return "", core.NewError(core.ErrorCodeTenantNotFound, op, "target tenant lifecycle row does not exist", false)
			}
			return "", classifyPGError(op, err)
		}
		if !lifecycleTransitionAllowed(core.TenantLifecycleState(stateText), core.TenantRestoring) {
			return "", lifecycleStateError(op, core.TenantLifecycleState(stateText))
		}
		tag, err := tx.Exec(ctx, `UPDATE tenantdb_control.tenant_lifecycle SET state='restoring',record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid AND record_version=$2`, string(targetKey), version)
		if err != nil {
			return "", classifyPGError(op, err)
		}
		if tag.RowsAffected() != 1 {
			return "", core.NewError(core.ErrorCodeLifecycleOperationConflict, op, "tenant lifecycle restore CAS conflict", true)
		}
		if targetKey != bundle.TenantKey {
			for _, table := range plan.InsertOrder {
				stageQ, _ := QuoteQualifiedIdentifier(staging, table.Table)
				if _, err := tx.Exec(ctx, "UPDATE "+stageQ+" SET "+mustQuote(table.TenantColumn)+" = $1::uuid", string(targetKey)); err != nil {
					return "", classifyPGError(op, err)
				}
			}
		}
		var existingRows int64
		for _, table := range plan.InsertOrder {
			n, err := restoreRowsForTable(ctx, tx, table, targetKey)
			if err != nil {
				return "", classifyPGError(op, err)
			}
			existingRows += n
		}
		if existingRows != 0 && options.Policy == RestoreFailOnExisting {
			return "", core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant rows already exist", false)
		}
		if options.Policy == RestoreReplaceAfterQuiescence {
			for _, table := range plan.DeleteOrder {
				q, _ := QuoteQualifiedIdentifier(table.Schema, table.Table)
				if _, err := tx.Exec(ctx, "DELETE FROM "+q+" WHERE "+mustQuote(table.TenantColumn)+" = $1::uuid", string(targetKey)); err != nil {
					return "", classifyPGError(op, err)
				}
			}
		}
	} else {
		newKey, err := core.NewTenantKey()
		if err != nil {
			return "", err
		}
		targetKey = newKey
		if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.tenant_identity(tenant_key,tenant_id,isolation) VALUES($1::uuid,$2,'postgres-query')`, string(newKey), string(options.TargetTenantID)); err != nil {
			return "", classifyPGError(op, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO tenantdb_control.tenant_lifecycle(tenant_key,state,lifecycle_generation,record_version) VALUES($1::uuid,'restoring',1,1)`, string(newKey)); err != nil {
			return "", classifyPGError(op, err)
		}
		lockKey, err := LifecycleAdvisoryLockKey(newKey)
		if err != nil {
			return "", err
		}
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1::bigint)", lockKey); err != nil {
			return "", classifyPGError(op, err)
		}
		for _, table := range plan.InsertOrder {
			stageQ, _ := QuoteQualifiedIdentifier(staging, table.Table)
			if _, err := tx.Exec(ctx, "UPDATE "+stageQ+" SET "+mustQuote(table.TenantColumn)+" = $1::uuid", string(newKey)); err != nil {
				return "", classifyPGError(op, err)
			}
		}
	}
	for _, table := range plan.InsertOrder {
		sourceQ, _ := QuoteQualifiedIdentifier(staging, table.Table)
		targetQ, _ := QuoteQualifiedIdentifier(table.Schema, table.Table)
		quoted := make([]string, len(table.Bundle.Columns))
		for i, c := range table.Bundle.Columns {
			quoted[i] = mustQuote(c)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO "+targetQ+" ("+strings.Join(quoted, ",")+") SELECT "+strings.Join(quoted, ",")+" FROM "+sourceQ); err != nil {
			return "", classifyPGError(op, err)
		}
		var restored int64
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+targetQ+" WHERE "+mustQuote(table.TenantColumn)+"=$1::uuid", string(targetKey)).Scan(&restored); err != nil {
			return "", classifyPGError(op, err)
		}
		if restored != table.Bundle.RowCount {
			return "", core.NewError(core.ErrorCodeRestoreFailed, op, "post-restore row count validation failed", false)
		}
	}
	if err := repairRestoredSequences(ctx, tx, plan); err != nil {
		return "", err
	}
	if err := validateForeignKeyCompletion(ctx, tx, plan, targetKey); err != nil {
		return "", err
	}
	var finalState string
	var finalVersion int64
	if err := tx.QueryRow(ctx, `SELECT state,record_version FROM tenantdb_control.tenant_lifecycle WHERE tenant_key=$1::uuid FOR UPDATE`, string(targetKey)).Scan(&finalState, &finalVersion); err != nil {
		return "", classifyPGError(op, err)
	}
	if finalState != string(core.TenantRestoring) {
		return "", core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant lifecycle is not in the validated restoring state before activation", false)
	}
	tag, err := tx.Exec(ctx, `UPDATE tenantdb_control.tenant_lifecycle SET state=$3,record_version=record_version+1,updated_at=now() WHERE tenant_key=$1::uuid AND record_version=$2 AND state='restoring'`, string(targetKey), finalVersion, string(options.TargetTenantState))
	if err != nil {
		return "", classifyPGError(op, err)
	}
	if tag.RowsAffected() != 1 {
		return "", core.NewError(core.ErrorCodeLifecycleOperationConflict, op, "tenant lifecycle activation CAS conflict", true)
	}
	eventID, err := core.NewUUIDv7()
	if err == nil {
		_, _ = tx.Exec(ctx, `INSERT INTO tenantdb_control.control_audit_event(event_id,event_type,actor_ref,tenant_key,operation_id,artifact_id,outcome,created_at,privacy_class) VALUES($1,'postgres.restore.query.completed','tenantdb_control',$2::uuid,$3,$4,'success',now(),'pseudonymous')`, eventID, string(targetKey), eventID, string(bundle.ArtifactID))
	}
	if err := tx.Commit(ctx); err != nil {
		return "", classifyPGError(op, err)
	}
	committed = true
	return targetKey, nil
}

// RestoreQueryTenant validates the complete artifact/inventory contract, loads
// staging tables in dependency order, quiesces and validates lifecycle state,
// verifies foreign-key completion, and only then publishes activation in one
// transaction. No partial row set is visible under an active tenant state.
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
	// Legacy callers that predate RestoreKind use the conflict-policy-derived
	// default. Explicit restore kinds then share the exact cross-language
	// publication matrix: repair/failover and export-import never archive,
	// archive restore may archive, and restore-test is archival-only.
	if options.Kind != "" {
		if err := options.Kind.Validate(); err != nil {
			return nil, err
		}
	} else if options.Policy == RestoreImportAsNewTenant {
		options.Kind = core.RestoreKindExportImport
	} else {
		options.Kind = core.RestoreKindSameOwnerRepair
	}
	if options.TargetTenantState == "" {
		if options.Kind == core.RestoreKindRestoreTest {
			options.TargetTenantState = core.TenantArchived
		} else {
			options.TargetTenantState = core.TenantActive
		}
	}
	if options.TargetTenantState != core.TenantActive && options.TargetTenantState != core.TenantSuspended && options.TargetTenantState != core.TenantArchived {
		return nil, core.NewError(core.ErrorCodeRestoreFailed, op, "restore target tenant state must be active, suspended, or archived", false)
	}
	allowedStates := map[core.RestoreKind]map[core.TenantLifecycleState]bool{
		core.RestoreKindSameOwnerRepair: {core.TenantActive: true, core.TenantSuspended: true},
		core.RestoreKindRestoreFailover: {core.TenantActive: true, core.TenantSuspended: true},
		core.RestoreKindArchiveRestore:  {core.TenantActive: true, core.TenantSuspended: true, core.TenantArchived: true},
		core.RestoreKindExportImport:    {core.TenantActive: true, core.TenantSuspended: true},
		core.RestoreKindRestoreTest:     {core.TenantArchived: true},
	}
	if !allowedStates[options.Kind][options.TargetTenantState] {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, op, "restore kind cannot publish the requested tenant state", false)
	}
	switch options.Kind {
	case core.RestoreKindExportImport:
		if options.Policy == RestoreFailOnExisting {
			return nil, core.NewError(core.ErrorCodeRestoreFailed, op, "export-import requires a new incarnation or an explicit replace-after-quiescence overwrite workflow", false)
		}
	case core.RestoreKindSameOwnerRepair, core.RestoreKindRestoreFailover:
		if options.Policy == RestoreImportAsNewTenant {
			return nil, core.NewError(core.ErrorCodeRestoreFailed, op, "same-owner-repair and restore-failover cannot allocate a new tenant incarnation", false)
		}
	case core.RestoreKindArchiveRestore:
		if options.Policy != RestoreImportAsNewTenant {
			return nil, core.NewError(core.ErrorCodeRestoreFailed, op, "archive-restore in postgres QUERY must allocate a new tenant incarnation", false)
		}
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
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "artifact inventory version is incompatible", false)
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
	targetKey, err := queryRestoreTargetKey(bundle, options)
	if err != nil {
		return nil, err
	}
	if targetKey != bundle.TenantKey {
		if err := cp.AssertRestoreNotSuppressed(ctx, targetKey); err != nil {
			return nil, err
		}
	}
	plan, err := validateCopyBundleAgainstInventory(ctx, cp, options.Inventory, bundle)
	if err != nil {
		return nil, err
	}
	if err := prevalidateQueryRestoreTarget(ctx, cp, bundle, options); err != nil {
		return nil, err
	}
	staging := randomStagingSchema()
	rows, err := createStagingAndLoad(ctx, cp, plan, files, staging)
	if err != nil {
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
	if err := validateStagedTenantKeys(ctx, cp, plan, staging, bundle.TenantKey); err != nil {
		return nil, err
	}
	publishedTargetKey, err := publishRestoredRows(ctx, cp, bundle, plan, staging, options)
	if err != nil {
		return nil, err
	}
	return &QueryRestoreResult{SourceTenantKey: bundle.TenantKey, TargetTenantKey: publishedTargetKey, RowsRestored: rows, Policy: options.Policy, Kind: options.Kind, TargetTenantState: options.TargetTenantState}, nil
}
