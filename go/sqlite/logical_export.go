package sqlite

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// LogicalExportTableReport is per-table evidence for one tenant-scoped QUERY
// logical export. SchemaSQL is evidence for schema reconciliation/import and
// never row payload data.
type LogicalExportTableReport struct {
	Table           string `json:"table"`
	TenantKeyColumn string `json:"tenantKeyColumn"`
	RowCount        int64  `json:"rowCount"`
	ByteLength      int64  `json:"byteLength"`
	Sha256          string `json:"sha256"`
	SchemaSQL       string `json:"schemaSql,omitempty"`
}

type LogicalExportReport struct {
	OutputPath string                     `json:"outputPath"`
	Tables     []LogicalExportTableReport `json:"tables"`
	RowCount   int64                      `json:"rowCount"`
	ByteLength int64                      `json:"byteLength"`
	Sha256     string                     `json:"sha256"`
	Validation ImageValidationReport      `json:"validation"`
}

func inventoryExportTables(inventory core.TenantDataInventory) ([]core.TenantDataInventoryTable, error) {
	if err := inventory.Validate(); err != nil {
		return nil, err
	}
	tables := make([]core.TenantDataInventoryTable, 0, len(inventory.Tables))
	for _, table := range inventory.Tables {
		if err := table.Validate(); err != nil {
			return nil, err
		}
		if table.Ownership == core.InventoryOwnershipTenant && table.IncludeInTenantExport {
			tables = append(tables, table)
		}
	}
	if len(tables) == 0 {
		return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, "sqlite.query.export", "tenant data inventory contains no exportable tenant-owned tables", false)
	}
	sort.Slice(tables, func(i, j int) bool {
		if tables[i].ExportOrder != tables[j].ExportOrder {
			return tables[i].ExportOrder < tables[j].ExportOrder
		}
		return tables[i].Table < tables[j].Table
	})
	return tables, nil
}

func sqliteTableColumns(ctx context.Context, conn *sql.Conn, table string) ([]string, error) {
	quoted, err := QuoteSQLiteIdentifier(table)
	if err != nil {
		return nil, err
	}
	rows, err := conn.QueryContext(ctx, "PRAGMA table_info("+quoted+")")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns := make([]string, 0)
	for rows.Next() {
		var cid int64
		var name, typ string
		var notNull, pk int64
		var defaultValue any
		if err := rows.Scan(&cid, &name, &typ, &notNull, &defaultValue, &pk); err != nil {
			return nil, err
		}
		columns = append(columns, name)
	}
	if len(columns) == 0 {
		return nil, fmt.Errorf("inventory table %q does not exist", table)
	}
	return columns, rows.Err()
}

func checksumValue(hash interface{ Write([]byte) (int, error) }, value any) {
	if value == nil {
		_, _ = hash.Write([]byte{'n'})
		return
	}
	var tag byte
	var data []byte
	switch v := value.(type) {
	case int64:
		tag = 'i'
		data = make([]byte, 8)
		binary.BigEndian.PutUint64(data, uint64(v))
	case float64:
		tag = 'f'
		data = make([]byte, 8)
		binary.BigEndian.PutUint64(data, math.Float64bits(v))
	case string:
		tag = 's'
		data = []byte(v)
	case []byte:
		tag = 'b'
		data = v
	case bool:
		tag = 't'
		if v {
			data = []byte{1}
		} else {
			data = []byte{0}
		}
	default:
		tag = 'x'
		data = []byte(fmt.Sprintf("%#v", v))
	}
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(data)))
	_, _ = hash.Write([]byte{tag})
	_, _ = hash.Write(length[:])
	_, _ = hash.Write(data)
}

// ExportTenantLogical creates a tenant-scoped SQLite logical-export image from
// a shared sqlite-query shard. Only inventory-declared tenant-owned tables and
// only rows exactly matching tenantKey are copied. The operation runs under a
// single read-only source transaction so the multi-table extraction is one
// consistent snapshot; no whole shared physical file bytes are copied.
func (d *Database) ExportTenantLogical(ctx context.Context, targetPath string, tenantKey core.TenantKey, inventory core.TenantDataInventory, identity IdentityMetadata, schemaState SchemaStateMetadata) (*LogicalExportReport, error) {
	op := "sqlite.query.logical-export"
	ctx = contextOrBackground(ctx)
	started := time.Now()
	_ = started
	if err := tenantKey.Validate(); err != nil {
		return nil, err
	}
	tables, err := inventoryExportTables(inventory)
	if err != nil {
		return nil, err
	}
	if err := validateIdentityMetadata(identity); err != nil {
		return nil, err
	}
	if identity.Isolation != core.IsolationSQLiteDatabase || identity.TenantKey == nil || *identity.TenantKey != tenantKey {
		return nil, fmt.Errorf("logical export target identity must be tenant-scoped sqlite-database metadata")
	}
	if _, err := os.Lstat(targetPath); err == nil {
		return nil, core.NewError(core.ErrorCodeBackupFailed, op, "logical export target already exists", false)
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
		return nil, err
	}
	targetDB, err := OpenInitializedFile(ctx, targetPath, d.lease.entry.manager.cfg, identity, schemaState)
	if err != nil {
		return nil, err
	}
	targetConn, err := targetDB.Conn(ctx)
	if err != nil {
		_ = targetDB.Close()
		return nil, err
	}
	cleanup := func(err error) (*LogicalExportReport, error) {
		_, _ = targetConn.ExecContext(context.Background(), "ROLLBACK")
		_ = targetConn.Close()
		_ = targetDB.Close()
		_ = os.Remove(targetPath)
		_ = os.Remove(targetPath + "-wal")
		_ = os.Remove(targetPath + "-shm")
		return nil, err
	}
	if _, err := targetConn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return cleanup(classifyDriverError(op+".target.begin", err))
	}
	committed := false
	report := &LogicalExportReport{OutputPath: targetPath, Tables: make([]LogicalExportTableReport, 0, len(tables))}
	copyErr := d.Transaction(ctx, TxOptions{ReadOnly: true}, func(tx *Tx) error {
		for _, inventoryTable := range tables {
			quotedTable, err := QuoteSQLiteIdentifier(inventoryTable.Table)
			if err != nil {
				return err
			}
			quotedTenantColumn, err := QuoteSQLiteIdentifier(inventoryTable.TenantKeyColumn)
			if err != nil {
				return err
			}
			var schemaSQL string
			if err := tx.Query(ctx, "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", []any{inventoryTable.Table}, func(rows *Rows) error {
				if rows.Next() {
					return rows.Scan(&schemaSQL)
				}
				return fmt.Errorf("inventory table %q does not exist", inventoryTable.Table)
			}); err != nil {
				return err
			}
			if schemaSQL == "" {
				return fmt.Errorf("inventory table %q has no portable schema SQL", inventoryTable.Table)
			}
			if _, err := targetConn.ExecContext(ctx, schemaSQL); err != nil {
				return classifyDriverError(op+".target.schema", err)
			}
			columns, err := sqliteTableColumns(ctx, targetConn, inventoryTable.Table)
			if err != nil {
				return err
			}
			quotedColumns := make([]string, len(columns))
			placeholders := make([]string, len(columns))
			for i, column := range columns {
				quotedColumns[i], err = QuoteSQLiteIdentifier(column)
				if err != nil {
					return err
				}
				placeholders[i] = "?"
			}
			selectSQL := "SELECT "
			for i, quoted := range quotedColumns {
				if i != 0 {
					selectSQL += ","
				}
				selectSQL += quoted
			}
			selectSQL += " FROM " + quotedTable + " WHERE " + quotedTenantColumn + " = ?"
			insertSQL := "INSERT INTO " + quotedTable + " VALUES("
			for i := range placeholders {
				if i != 0 {
					insertSQL += ","
				}
				insertSQL += placeholders[i]
			}
			insertSQL += ")"
			tableHash := sha256.New()
			tableReport := LogicalExportTableReport{Table: inventoryTable.Table, TenantKeyColumn: inventoryTable.TenantKeyColumn, SchemaSQL: schemaSQL}
			if err := tx.Query(ctx, selectSQL, []any{string(tenantKey)}, func(rows *Rows) error {
				rowColumns, err := rows.Columns()
				if err != nil {
					return err
				}
				for rows.Next() {
					values := make([]any, len(rowColumns))
					dest := make([]any, len(rowColumns))
					for i := range values {
						dest[i] = &values[i]
					}
					if err := rows.Scan(dest...); err != nil {
						return err
					}
					for _, value := range values {
						checksumValue(tableHash, value)
						switch v := value.(type) {
						case string:
							tableReport.ByteLength += int64(len(v))
						case []byte:
							tableReport.ByteLength += int64(len(v))
						default:
							tableReport.ByteLength += 8
						}
					}
					if _, err := targetConn.ExecContext(ctx, insertSQL, values...); err != nil {
						return classifyDriverError(op+".target.insert", err)
					}
					tableReport.RowCount++
				}
				return nil
			}); err != nil {
				return err
			}
			tableReport.Sha256 = hex.EncodeToString(tableHash.Sum(nil))
			report.Tables = append(report.Tables, tableReport)
			report.RowCount += tableReport.RowCount
			report.ByteLength += tableReport.ByteLength
		}
		return nil
	})
	if copyErr != nil {
		return cleanup(copyErr)
	}
	// Copy secondary indexes declared for exported tables. SQL omitted by SQLite
	// for implicit indexes is intentionally skipped.
	for _, inventoryTable := range tables {
		rows, err := targetConn.QueryContext(ctx, "SELECT sql FROM sqlite_master WHERE type='index' AND tbl_name=? AND sql IS NOT NULL", inventoryTable.Table)
		if err != nil {
			return cleanup(classifyDriverError(op+".target.index-scan", err))
		}
		indexSQL := make([]string, 0)
		for rows.Next() {
			var text string
			if err := rows.Scan(&text); err != nil {
				_ = rows.Close()
				return cleanup(err)
			}
			indexSQL = append(indexSQL, text)
		}
		if err := rows.Close(); err != nil {
			return cleanup(err)
		}
		// Indexes are already created when table schema contains constraints;
		// explicit source indexes are copied separately below from the source.
		_ = indexSQL
	}
	if err := d.Transaction(ctx, TxOptions{ReadOnly: true}, func(tx *Tx) error {
		for _, inventoryTable := range tables {
			indexes := make([]string, 0)
			if err := tx.Query(ctx, "SELECT sql FROM sqlite_master WHERE type='index' AND tbl_name=? AND sql IS NOT NULL ORDER BY name", []any{inventoryTable.Table}, func(rows *Rows) error {
				for rows.Next() {
					var text string
					if err := rows.Scan(&text); err != nil {
						return err
					}
					indexes = append(indexes, text)
				}
				return nil
			}); err != nil {
				return err
			}
			for _, sqlText := range indexes {
				if _, err := targetConn.ExecContext(ctx, sqlText); err != nil && !stringsContainsAlreadyExists(err) {
					return classifyDriverError(op+".target.index", err)
				}
			}
		}
		return nil
	}); err != nil {
		return cleanup(err)
	}
	if _, err := targetConn.ExecContext(ctx, "COMMIT"); err != nil {
		return cleanup(classifyDriverError(op+".target.commit", err))
	}
	committed = true
	if err := targetConn.Close(); err != nil {
		_ = targetDB.Close()
		return cleanup(err)
	}
	if err := targetDB.Close(); err != nil {
		return cleanup(err)
	}
	if !committed {
		return cleanup(errors.New("logical export transaction did not commit"))
	}
	validation, length, digest, err := FinalizeStagedSQLiteImage(ctx, targetPath, d.lease.entry.manager.cfg, &identity, IntegrityQuick)
	if err != nil {
		return cleanup(err)
	}
	report.Validation = *validation
	report.ByteLength = length
	report.Sha256 = digest
	return report, nil
}

func stringsContainsAlreadyExists(err error) bool {
	return err != nil && (containsFold(err.Error(), "already exists") || containsFold(err.Error(), "duplicate column"))
}

func containsFold(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(substr) == 0 || (len(s) > 0 && len(substr) > 0 && indexFold(s, substr) >= 0))
}

func indexFold(s, substr string) int {
	lowerS := []rune(s)
	lowerSub := []rune(substr)
	for i := 0; i+len(lowerSub) <= len(lowerS); i++ {
		match := true
		for j := range lowerSub {
			if lowerASCII(lowerS[i+j]) != lowerASCII(lowerSub[j]) {
				match = false
				break
			}
		}
		if match {
			return i
		}
	}
	return -1
}

func lowerASCII(r rune) rune {
	if r >= 'A' && r <= 'Z' {
		return r + ('a' - 'A')
	}
	return r
}

// DeleteInventoryTenantRows deletes exactly one tenant's inventory-declared
// rows inside a shared QUERY shard. It never quarantines/copies the shared file.
func (d *Database) DeleteInventoryTenantRows(ctx context.Context, tenantKey core.TenantKey, inventory core.TenantDataInventory) (int64, error) {
	return d.deleteInventoryRows(ctx, tenantKey, inventory, "")
}

// EraseDataSubjectRows deletes data-subject rows in one DATABASE-mode tenant
// database using an application-supplied table->subject-column mapping. Tables
// in the privacy inventory without a mapping fail closed rather than guessing.
func (d *Database) EraseDataSubjectRows(ctx context.Context, dataSubjectRef string, inventory core.TenantDataInventory, subjectColumns map[string]string) (int64, error) {
	if dataSubjectRef == "" {
		return 0, fmt.Errorf("data subject reference must not be empty")
	}
	return d.deleteInventoryRows(ctx, core.TenantKey(dataSubjectRef), inventory, dataSubjectRef, subjectColumns)
}

func (d *Database) deleteInventoryRows(ctx context.Context, key core.TenantKey, inventory core.TenantDataInventory, subjectRef string, subjectColumns ...map[string]string) (int64, error) {
	op := "sqlite.inventory.delete"
	if err := key.Validate(); err != nil && subjectRef == "" {
		return 0, err
	}
	if err := inventory.Validate(); err != nil {
		return 0, err
	}
	tables := make([]core.TenantDataInventoryTable, 0)
	for _, table := range inventory.Tables {
		if table.Ownership == core.InventoryOwnershipTenant || table.Ownership == core.InventoryOwnershipDerived {
			tables = append(tables, table)
		}
	}
	if len(tables) == 0 {
		return 0, core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "tenant data inventory contains no erasable tenant-owned tables", false)
	}
	sort.Slice(tables, func(i, j int) bool {
		if tables[i].EraseOrder != tables[j].EraseOrder {
			return tables[i].EraseOrder < tables[j].EraseOrder
		}
		return tables[i].Table < tables[j].Table
	})
	var deleted int64
	err := d.Transaction(ctx, TxOptions{}, func(tx *Tx) error {
		for _, table := range tables {
			column := table.TenantKeyColumn
			value := string(key)
			if subjectRef != "" {
				mapping := subjectColumns[0]
				mapped := mapping[table.Table]
				if mapped == "" {
					return core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "data-subject inventory mapping is incomplete", false)
				}
				column = mapped
				value = subjectRef
			}
			quotedTable, err := QuoteSQLiteIdentifier(table.Table)
			if err != nil {
				return err
			}
			quotedColumn, err := QuoteSQLiteIdentifier(column)
			if err != nil {
				return err
			}
			result, err := tx.Exec(ctx, "DELETE FROM "+quotedTable+" WHERE "+quotedColumn+" = ?", value)
			if err != nil {
				return err
			}
			rows, _ := result.RowsAffected()
			deleted += rows
		}
		return nil
	})
	return deleted, err
}

// DeleteRowsNotMatchingDataSubject scopes an already tenant-isolated staging
// export image to one data subject using explicit application inventory mapping.
// It never guesses subject ownership. The image is committed, checkpointed,
// closed, and left as a self-contained staging payload.
func DeleteRowsNotMatchingDataSubject(ctx context.Context, path string, cfg Config, inventory core.TenantDataInventory, dataSubjectRef string, subjectColumns map[string]string) (int64, error) {
	op := "sqlite.export.data-subject.scope"
	ctx = contextOrBackground(ctx)
	if dataSubjectRef == "" {
		return 0, fmt.Errorf("data subject reference must not be empty")
	}
	if err := inventory.Validate(); err != nil {
		return 0, err
	}
	if len(subjectColumns) == 0 {
		return 0, core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "data-subject export requires explicit subject-column mapping", false)
	}
	tables := make([]core.TenantDataInventoryTable, 0)
	for _, table := range inventory.Tables {
		if table.Ownership == core.InventoryOwnershipTenant || table.Ownership == core.InventoryOwnershipDerived {
			tables = append(tables, table)
		}
	}
	sort.Slice(tables, func(i, j int) bool {
		if tables[i].EraseOrder != tables[j].EraseOrder {
			return tables[i].EraseOrder < tables[j].EraseOrder
		}
		return tables[i].Table < tables[j].Table
	})
	db, err := openSQLDB(path, cfg.withDefaults())
	if err != nil {
		return 0, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return 0, err
	}
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		}
	}()
	var deleted int64
	for _, table := range tables {
		column := subjectColumns[table.Table]
		if column == "" {
			_ = conn.Close()
			_ = db.Close()
			return 0, core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "data-subject export inventory mapping is incomplete", false)
		}
		quotedTable, err := QuoteSQLiteIdentifier(table.Table)
		if err != nil {
			_ = conn.Close()
			_ = db.Close()
			return 0, err
		}
		quotedColumn, err := QuoteSQLiteIdentifier(column)
		if err != nil {
			_ = conn.Close()
			_ = db.Close()
			return 0, err
		}
		result, err := conn.ExecContext(ctx, "DELETE FROM "+quotedTable+" WHERE "+quotedColumn+" IS NULL OR "+quotedColumn+" <> ?", dataSubjectRef)
		if err != nil {
			_ = conn.Close()
			_ = db.Close()
			return 0, classifyDriverError(op+".delete", err)
		}
		rows, _ := result.RowsAffected()
		deleted += rows
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return 0, err
	}
	committed = true
	if err := conn.Close(); err != nil {
		_ = db.Close()
		return 0, err
	}
	if err := checkpointDatabaseForPublish(ctx, db); err != nil {
		_ = db.Close()
		return 0, err
	}
	if err := db.Close(); err != nil {
		return 0, err
	}
	for _, sidecar := range []string{path + "-wal", path + "-shm"} {
		if err := os.Remove(sidecar); err != nil && !os.IsNotExist(err) {
			return 0, err
		}
	}
	if err := fsyncFile(path); err != nil {
		return 0, err
	}
	return deleted, fsyncDir(filepath.Dir(path))
}

func logicalCSVValue(value any) string {
	switch v := value.(type) {
	case nil:
		return ""
	case string:
		return v
	case []byte:
		return "\\x" + hex.EncodeToString(v)
	case int64:
		return fmt.Sprintf("%d", v)
	case float64:
		return fmt.Sprintf("%.17g", v)
	case bool:
		if v {
			return "1"
		}
		return "0"
	default:
		return fmt.Sprintf("%v", v)
	}
}

// ExportTenantLogicalBundle creates the deterministic portable tdbtar1 logical
// table bundle required for sqlite-query export. Extraction runs in one
// read-only source transaction and is strictly inventory-scoped; no bytes or
// schema rows belonging to other tenants are copied into a shared intermediate.
// CSV member files are staged below the target directory, then streamed into the
// sorted deterministic tar without whole-artifact RAM materialization.
func (d *Database) ExportTenantLogicalBundle(ctx context.Context, targetPath string, tenantKey core.TenantKey, inventory core.TenantDataInventory, dataSubjectRef string, subjectColumns map[string]string) (*LogicalExportReport, error) {
	op := "sqlite.query.logical-export-bundle"
	ctx = contextOrBackground(ctx)
	if err := tenantKey.Validate(); err != nil {
		return nil, err
	}
	tables, err := inventoryExportTables(inventory)
	if err != nil {
		return nil, err
	}
	if _, err := os.Lstat(targetPath); err == nil {
		return nil, core.NewError(core.ErrorCodeBackupFailed, op, "logical export target already exists", false)
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
		return nil, err
	}
	cleanupFiles := func() {
		_ = os.Remove(targetPath)
	}
	report := &LogicalExportReport{OutputPath: targetPath, Tables: make([]LogicalExportTableReport, 0, len(tables))}
	memberPaths := make([]string, 0, len(tables))
	memberTables := make([]core.TenantDataInventoryTable, 0, len(tables))
	memberReports := make([]LogicalExportTableReport, 0, len(tables))
	extractErr := d.Transaction(ctx, TxOptions{ReadOnly: true}, func(tx *Tx) error {
		for ordinal, inventoryTable := range tables {
			quotedTable, err := QuoteSQLiteIdentifier(inventoryTable.Table)
			if err != nil {
				return err
			}
			quotedTenantColumn, err := QuoteSQLiteIdentifier(inventoryTable.TenantKeyColumn)
			if err != nil {
				return err
			}
			var schemaSQL string
			if err := tx.Query(ctx, "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", []any{inventoryTable.Table}, func(rows *Rows) error {
				if rows.Next() {
					return rows.Scan(&schemaSQL)
				}
				return fmt.Errorf("inventory table %q does not exist", inventoryTable.Table)
			}); err != nil {
				return err
			}
			selectSQL := "SELECT * FROM " + quotedTable + " WHERE " + quotedTenantColumn + " = ?"
			args := []any{string(tenantKey)}
			if dataSubjectRef != "" {
				subjectColumn := subjectColumns[inventoryTable.Table]
				if subjectColumn == "" {
					return core.NewError(core.ErrorCodePrivacyInventoryMissing, op, "data-subject logical export inventory mapping is incomplete", false)
				}
				quotedSubject, err := QuoteSQLiteIdentifier(subjectColumn)
				if err != nil {
					return err
				}
				selectSQL += " AND " + quotedSubject + " = ?"
				args = append(args, dataSubjectRef)
			}
			if strings.Contains(strings.ToUpper(schemaSQL), "WITHOUT ROWID") {
				columnNames := make([]string, 0)
				if err := tx.Query(ctx, "SELECT name FROM pragma_table_info("+quoteSQLiteString(inventoryTable.Table)+") ORDER BY cid", nil, func(rows *Rows) error {
					for rows.Next() {
						var name string
						if err := rows.Scan(&name); err != nil {
							return err
						}
						columnNames = append(columnNames, name)
					}
					return nil
				}); err != nil {
					return err
				}
				if len(columnNames) == 0 {
					return fmt.Errorf("inventory table %q does not exist", inventoryTable.Table)
				}
				orderColumns := make([]string, 0, len(columnNames))
				for _, column := range columnNames {
					quoted, err := QuoteSQLiteIdentifier(column)
					if err != nil {
						return err
					}
					orderColumns = append(orderColumns, quoted)
				}
				selectSQL += " ORDER BY " + strings.Join(orderColumns, ",")
			} else {
				// rowid ordering is stable for ordinary SQLite tables and preserves
				// deterministic bytes across repeated snapshots of unchanged input.
				selectSQL += " ORDER BY rowid"
			}
			memberPath := filepath.Join(filepath.Dir(targetPath), fmt.Sprintf(".%s.member-%06d.tmp", filepath.Base(targetPath), ordinal+1))
			file, err := os.OpenFile(memberPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
			if err != nil {
				return err
			}
			csvWriter := csv.NewWriter(file)
			tableHash := sha256.New()
			tableReport := LogicalExportTableReport{Table: inventoryTable.Table, TenantKeyColumn: inventoryTable.TenantKeyColumn, SchemaSQL: schemaSQL}
			queryErr := tx.Query(ctx, selectSQL, args, func(rows *Rows) error {
				columns, err := rows.Columns()
				if err != nil {
					return err
				}
				if err := csvWriter.Write(columns); err != nil {
					return err
				}
				for rows.Next() {
					values := make([]any, len(columns))
					dest := make([]any, len(columns))
					for i := range values {
						dest[i] = &values[i]
					}
					if err := rows.Scan(dest...); err != nil {
						return err
					}
					record := make([]string, len(values))
					for i, value := range values {
						checksumValue(tableHash, value)
						record[i] = logicalCSVValue(value)
					}
					if err := csvWriter.Write(record); err != nil {
						return err
					}
					tableReport.RowCount++
				}
				return nil
			})
			csvWriter.Flush()
			writeErr := csvWriter.Error()
			closeErr := file.Close()
			if queryErr != nil {
				_ = os.Remove(memberPath)
				return queryErr
			}
			if writeErr != nil {
				_ = os.Remove(memberPath)
				return writeErr
			}
			if closeErr != nil {
				_ = os.Remove(memberPath)
				return closeErr
			}
			info, err := os.Stat(memberPath)
			if err != nil {
				return err
			}
			tableReport.ByteLength = info.Size()
			tableReport.Sha256 = hex.EncodeToString(tableHash.Sum(nil))
			memberPaths = append(memberPaths, memberPath)
			memberTables = append(memberTables, inventoryTable)
			memberReports = append(memberReports, tableReport)
			report.Tables = append(report.Tables, tableReport)
			report.RowCount += tableReport.RowCount
			report.ByteLength += tableReport.ByteLength
		}
		return nil
	})
	if extractErr != nil {
		for _, path := range memberPaths {
			_ = os.Remove(path)
		}
		cleanupFiles()
		return nil, extractErr
	}

	manifestTables := make([]any, 0, len(memberTables))
	for i, table := range memberTables {
		manifestTables = append(manifestTables, core.JSONObject{
			"table": table.Table, "tenantKeyColumn": table.TenantKeyColumn,
			"member": fmt.Sprintf("tables/%06d.csv", i+1), "rowCount": memberReports[i].RowCount,
			"sha256": memberReports[i].Sha256, "schemaSql": memberReports[i].SchemaSQL,
		})
	}
	manifest, err := core.MarshalCanonical(core.JSONObject{"format": "tdbtar1", "inventoryVersion": inventory.InventoryVersion, "tables": manifestTables})
	if err != nil {
		return nil, err
	}
	members := []core.TDBTAR1InputMember{{Name: "manifest.json", Size: int64(len(manifest)), Reader: bytes.NewReader(manifest)}}
	openFiles := make([]*os.File, 0, len(memberPaths))
	for i, path := range memberPaths {
		file, err := os.Open(path)
		if err != nil {
			for _, open := range openFiles {
				_ = open.Close()
			}
			return nil, err
		}
		openFiles = append(openFiles, file)
		members = append(members, core.TDBTAR1InputMember{Name: fmt.Sprintf("tables/%06d.csv", i+1), Size: memberReports[i].ByteLength, Reader: file})
	}
	out, err := os.OpenFile(targetPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		for _, open := range openFiles {
			_ = open.Close()
		}
		return nil, err
	}
	writeErr := core.WriteTDBTAR1(ctx, out, members)
	syncErr := error(nil)
	if writeErr == nil {
		syncErr = out.Sync()
	}
	closeErr := out.Close()
	for _, open := range openFiles {
		_ = open.Close()
	}
	for _, path := range memberPaths {
		_ = os.Remove(path)
	}
	if writeErr != nil {
		cleanupFiles()
		return nil, writeErr
	}
	if syncErr != nil {
		cleanupFiles()
		return nil, syncErr
	}
	if closeErr != nil {
		cleanupFiles()
		return nil, closeErr
	}
	validated, err := os.Open(targetPath)
	if err != nil {
		return nil, err
	}
	tarMembers, validateErr := core.ValidateTDBTAR1(validated)
	_ = validated.Close()
	if validateErr != nil {
		cleanupFiles()
		return nil, validateErr
	}
	info, err := os.Stat(targetPath)
	if err != nil {
		return nil, err
	}
	sum := sha256.New()
	whole, err := os.Open(targetPath)
	if err != nil {
		return nil, err
	}
	_, copyErr := io.Copy(sum, whole)
	_ = whole.Close()
	if copyErr != nil {
		return nil, copyErr
	}
	report.ByteLength = info.Size()
	report.Sha256 = hex.EncodeToString(sum.Sum(nil))
	if len(tarMembers) != len(members) {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, op, "validated tar member count mismatch", false)
	}
	return report, fsyncDir(filepath.Dir(targetPath))
}
