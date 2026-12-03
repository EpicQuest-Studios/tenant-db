package sqlite

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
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

type logicalCSVField struct {
	text   string
	quoted bool
}

func quoteLogicalCSVText(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}

func writeLogicalCSVRecord(w io.Writer, fields []logicalCSVField) error {
	for i, field := range fields {
		if i != 0 {
			if _, err := io.WriteString(w, ","); err != nil {
				return err
			}
		}
		text := field.text
		if field.quoted {
			text = quoteLogicalCSVText(text)
		}
		if _, err := io.WriteString(w, text); err != nil {
			return err
		}
	}
	_, err := io.WriteString(w, "\r\n")
	return err
}

func logicalCSVHeader(columns []string) []logicalCSVField {
	fields := make([]logicalCSVField, len(columns))
	for i, column := range columns {
		fields[i] = logicalCSVField{text: column, quoted: true}
	}
	return fields
}

// logicalCSVValue encodes exactly one SQLite storage class using the portable
// tdbtar1 CSV lexical contract. SQL NULL is the bare NULL keyword, TEXT is
// always quoted (including empty text and the text "NULL"), numbers are
// unquoted numeric literals, and BLOBs are X'<lowercase-hex>'. REAL values
// always retain a fraction or exponent marker so their storage class is not
// confused with INTEGER.
func logicalCSVValue(value any) (logicalCSVField, error) {
	switch v := value.(type) {
	case nil:
		return logicalCSVField{text: "NULL"}, nil
	case string:
		return logicalCSVField{text: v, quoted: true}, nil
	case []byte:
		return logicalCSVField{text: "X'" + hex.EncodeToString(v) + "'"}, nil
	case int64:
		return logicalCSVField{text: strconv.FormatInt(v, 10)}, nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return logicalCSVField{}, fmt.Errorf("non-finite sqlite REAL values are not portable in logical CSV")
		}
		text := strconv.FormatFloat(v, 'g', -1, 64)
		if !strings.ContainsAny(text, ".eE") {
			text += ".0"
		}
		return logicalCSVField{text: text}, nil
	default:
		return logicalCSVField{}, fmt.Errorf("unsupported sqlite value runtime type %T", value)
	}
}

type logicalCSVReader struct {
	reader *bufio.Reader
}

func newLogicalCSVReader(r io.Reader) *logicalCSVReader {
	return &logicalCSVReader{reader: bufio.NewReader(r)}
}

func (r *logicalCSVReader) finishField(fields []logicalCSVField, field *strings.Builder, quoted bool) []logicalCSVField {
	return append(fields, logicalCSVField{text: field.String(), quoted: quoted})
}

func (r *logicalCSVReader) consumeLineEnd(first byte) error {
	if first == '\n' {
		return nil
	}
	next, err := r.reader.ReadByte()
	if err != nil {
		if err == io.EOF {
			return fmt.Errorf(" carriage return at end of CSV record is not followed by line feed")
		}
		return err
	}
	if next != '\n' {
		return fmt.Errorf("carriage return in CSV record is not followed by line feed")
	}
	return nil
}

// Read reads one RFC-4180 record while preserving whether each field was
// quoted. That distinction is part of the logical-export type contract and is
// deliberately not delegated to encoding/csv, which discards it.
func (r *logicalCSVReader) Read() ([]logicalCSVField, error) {
	fields := make([]logicalCSVField, 0, 8)
	var field strings.Builder
	quoted := false
	inQuotes := false
	afterQuote := false
	fieldStarted := false
	recordStarted := false
	for {
		c, err := r.reader.ReadByte()
		if err != nil {
			if err != io.EOF {
				return nil, err
			}
			if inQuotes {
				return nil, fmt.Errorf("quoted CSV field is unterminated")
			}
			if !recordStarted {
				return nil, io.EOF
			}
			fields = r.finishField(fields, &field, quoted)
			return fields, nil
		}
		recordStarted = true
		if inQuotes {
			if c != '"' {
				field.WriteByte(c)
				continue
			}
			next, err := r.reader.ReadByte()
			if err != nil {
				if err == io.EOF {
					inQuotes = false
					afterQuote = true
					continue
				}
				return nil, err
			}
			if next == '"' {
				field.WriteByte('"')
				continue
			}
			_ = r.reader.UnreadByte()
			inQuotes = false
			afterQuote = true
			continue
		}
		if afterQuote {
			switch c {
			case ',':
				fields = r.finishField(fields, &field, quoted)
				field.Reset()
				quoted = false
				afterQuote = false
				fieldStarted = false
				continue
			case '\r', '\n':
				if err := r.consumeLineEnd(c); err != nil {
					return nil, err
				}
				fields = r.finishField(fields, &field, quoted)
				return fields, nil
			default:
				return nil, fmt.Errorf("quoted CSV field is followed by non-delimiter data")
			}
		}
		if c == ',' {
			fields = r.finishField(fields, &field, quoted)
			field.Reset()
			quoted = false
			fieldStarted = false
			continue
		}
		if c == '\r' || c == '\n' {
			if err := r.consumeLineEnd(c); err != nil {
				return nil, err
			}
			fields = r.finishField(fields, &field, quoted)
			return fields, nil
		}
		if c == '"' {
			if fieldStarted {
				return nil, fmt.Errorf("unquoted CSV field contains a bare quote")
			}
			quoted = true
			inQuotes = true
			fieldStarted = true
			continue
		}
		fieldStarted = true
		field.WriteByte(c)
	}
}

var (
	logicalCSVIntegerPattern = regexp.MustCompile(`^-?(?:0|[1-9][0-9]*)$`)
	logicalCSVRealPattern    = regexp.MustCompile(`^-?(?:0|[1-9][0-9]*)(?:(?:\.[0-9]+)(?:[eE][+-]?[0-9]+)?|(?:[eE][+-]?[0-9]+))$`)
	logicalCSVBlobPattern    = regexp.MustCompile(`^X'[0-9a-f]*'$`)
)

func decodeLogicalCSVValue(field logicalCSVField) (any, error) {
	if field.quoted {
		return field.text, nil
	}
	text := field.text
	if text == "NULL" {
		return nil, nil
	}
	if logicalCSVBlobPattern.MatchString(text) {
		hexText := text[2 : len(text)-1]
		if len(hexText)%2 != 0 {
			return nil, fmt.Errorf("blob hex length is odd")
		}
		return hex.DecodeString(hexText)
	}
	if logicalCSVIntegerPattern.MatchString(text) {
		return strconv.ParseInt(text, 10, 64)
	}
	if logicalCSVRealPattern.MatchString(text) {
		return strconv.ParseFloat(text, 64)
	}
	return nil, fmt.Errorf("scalar is not an unambiguous logical CSV NULL/blob/integer/real literal")
}

// ExportTenantLogicalBundle creates the deterministic portable tdbtar1 logical
// table bundle required for sqlite-query export. Extraction runs in one
var logicalExportAfterTableState struct {
	sync.RWMutex
	hook func(ordinal int, table string) error
}

// SetLogicalExportAfterTableHook installs a deterministic synchronization hook
// for conformance snapshot tests. Production callers leave it unset; the hook is
// invoked inside the single read transaction after each exported table.
func SetLogicalExportAfterTableHook(hook func(ordinal int, table string) error) func() {
	logicalExportAfterTableState.Lock()
	previous := logicalExportAfterTableState.hook
	logicalExportAfterTableState.hook = hook
	logicalExportAfterTableState.Unlock()
	return func() {
		logicalExportAfterTableState.Lock()
		logicalExportAfterTableState.hook = previous
		logicalExportAfterTableState.Unlock()
	}
}

// read-only source transaction and is strictly inventory-scoped; no bytes or
// schema rows belonging to other tenants are copied into a shared intermediate.
// CSV member files are staged below the target directory, then streamed into the
// sorted deterministic tar without whole-artifact RAM materialization.
func (d *Database) ExportTenantLogicalBundle(ctx context.Context, targetPath string, tenantKey core.TenantKey, inventory core.TenantDataInventory, dataSubjectRef string, subjectColumns map[string]string) (*LogicalExportReport, error) {
	return d.exportTenantLogicalBundle(ctx, targetPath, tenantKey, inventory, dataSubjectRef, subjectColumns, nil)
}

// exportTenantLogicalBundle is the implementation behind ExportTenantLogicalBundle.
// afterTable is an internal deterministic test synchronization point; production
// callers pass nil. It never splits the source snapshot: all table extraction is
// inside the single transaction opened below.
func (d *Database) exportTenantLogicalBundle(ctx context.Context, targetPath string, tenantKey core.TenantKey, inventory core.TenantDataInventory, dataSubjectRef string, subjectColumns map[string]string, afterTable func(ordinal int, table string) error) (*LogicalExportReport, error) {
	op := "sqlite.query.logical-export-bundle"
	if afterTable == nil {
		logicalExportAfterTableState.RLock()
		afterTable = logicalExportAfterTableState.hook
		logicalExportAfterTableState.RUnlock()
	}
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
			buffered := bufio.NewWriter(file)
			tableHash := sha256.New()
			memberWriter := io.MultiWriter(buffered, tableHash)
			tableReport := LogicalExportTableReport{Table: inventoryTable.Table, TenantKeyColumn: inventoryTable.TenantKeyColumn, SchemaSQL: schemaSQL}
			queryErr := tx.Query(ctx, selectSQL, args, func(rows *Rows) error {
				columns, err := rows.Columns()
				if err != nil {
					return err
				}
				if err := writeLogicalCSVRecord(memberWriter, logicalCSVHeader(columns)); err != nil {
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
					record := make([]logicalCSVField, len(values))
					for i, value := range values {
						field, err := logicalCSVValue(value)
						if err != nil {
							return err
						}
						record[i] = field
					}
					if err := writeLogicalCSVRecord(memberWriter, record); err != nil {
						return err
					}
					tableReport.RowCount++
				}
				return nil
			})
			writeErr := buffered.Flush()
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
			if afterTable != nil {
				if err := afterTable(ordinal+1, inventoryTable.Table); err != nil {
					return err
				}
			}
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
		// rowCount is deliberately a JSON number in the portable logical-export
		// contract. Do not use an int64 here: canonical control-plane JSON encodes
		// int64 as a decimal string, while tdbtar1 manifests are cross-language
		// data artifacts rather than control-plane records.
		rowCount, err := logicalManifestRowCount(memberReports[i].RowCount)
		if err != nil {
			return nil, err
		}
		manifestTables = append(manifestTables, core.JSONObject{
			"table": table.Table, "tenantKeyColumn": table.TenantKeyColumn,
			"member": fmt.Sprintf("tables/%06d.csv", i+1), "rowCount": rowCount,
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

func logicalManifestRowCount(rowCount int64) (int, error) {
	const maxExactJSONInteger = int64(1<<53 - 1)
	maxInt := int64(int(^uint(0) >> 1))
	if rowCount < 0 || rowCount > maxExactJSONInteger || rowCount > maxInt {
		return 0, core.NewError(core.ErrorCodeArtifactFormatUnsupported, "sqlite.query.logical-export-bundle", "logical table row count cannot be represented exactly as a JSON number", false)
	}
	return int(rowCount), nil
}

type logicalBundleManifest struct {
	Format           string `json:"format"`
	InventoryVersion string `json:"inventoryVersion"`
	Tables           []struct {
		Table           string `json:"table"`
		TenantKeyColumn string `json:"tenantKeyColumn"`
		Member          string `json:"member"`
		RowCount        int    `json:"rowCount"`
		Sha256          string `json:"sha256"`
		SchemaSQL       string `json:"schemaSql"`
	} `json:"tables"`
}

// MaterializeLogicalExportBundle converts a validated tdbtar1 logical table
// bundle into a tenant-scoped SQLite database image at the same path. The
// input bundle is copied aside before replacement for compatibility with the
// original single-path API. Crash-safe lifecycle callers use
// MaterializeLogicalExportBundleToPath with separate immutable input and output
// staging paths.
func MaterializeLogicalExportBundle(ctx context.Context, targetPath string, cfg Config, identity IdentityMetadata, schemaState SchemaStateMetadata) error {
	tarCopy := targetPath + ".tdbtar-import.tmp"
	in, err := os.Open(targetPath)
	if err != nil {
		return err
	}
	out, err := os.OpenFile(tarCopy, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		_ = in.Close()
		return err
	}
	_, copyErr := io.Copy(out, in)
	syncErr := error(nil)
	if copyErr == nil {
		syncErr = out.Sync()
	}
	closeOutErr := out.Close()
	closeInErr := in.Close()
	if copyErr != nil || syncErr != nil || closeOutErr != nil || closeInErr != nil {
		_ = os.Remove(tarCopy)
		return firstNonNil(copyErr, syncErr, closeOutErr, closeInErr)
	}
	defer os.Remove(tarCopy)
	if err := os.Remove(targetPath); err != nil {
		return err
	}
	return MaterializeLogicalExportBundleToPath(ctx, tarCopy, targetPath, cfg, identity, schemaState)
}

// MaterializeLogicalExportBundleToPath materializes bundlePath into the
// separate, previously absent targetPath. Keeping the immutable extracted tar
// and materialized SQLite image in distinct operation staging files makes every
// destructive transformation restartable after a process crash. Import executes
// the manifest's portable table schema and inserts rows through SQLite typed
// parameters; no SQL text is interpolated. The resulting image carries tenant-db
// identity/schema metadata and is checkpointed as a normal self-contained
// SQLite payload.
func MaterializeLogicalExportBundleToPath(ctx context.Context, bundlePath, targetPath string, cfg Config, identity IdentityMetadata, schemaState SchemaStateMetadata) error {
	op := "sqlite.query.logical-export-import"
	ctx = contextOrBackground(ctx)
	if err := validateIdentityMetadata(identity); err != nil {
		return err
	}
	if identity.Isolation != core.IsolationSQLiteDatabase || identity.TenantKey == nil {
		return fmt.Errorf("logical import target identity must be tenant-scoped sqlite-database metadata")
	}
	validated, err := os.Open(bundlePath)
	if err != nil {
		return err
	}
	_, validateErr := core.ValidateTDBTAR1(validated)
	closeValidateErr := validated.Close()
	if validateErr != nil {
		return validateErr
	}
	if closeValidateErr != nil {
		return closeValidateErr
	}
	if _, err := os.Lstat(targetPath); err == nil {
		return core.NewError(core.ErrorCodeRestoreFailed, op, "logical materialization target already exists", false)
	} else if !os.IsNotExist(err) {
		return err
	}

	db, err := OpenInitializedFile(ctx, targetPath, cfg, identity, schemaState)
	if err != nil {
		return err
	}
	cleanupImage := func(err error) error {
		_ = db.Close()
		_ = os.Remove(targetPath)
		_ = os.Remove(targetPath + "-wal")
		_ = os.Remove(targetPath + "-shm")
		return err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return cleanupImage(err)
	}
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		_ = conn.Close()
		return cleanupImage(classifyDriverError(op+".begin", err))
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		}
	}()

	tarFile, err := os.Open(bundlePath)
	if err != nil {
		_ = conn.Close()
		return cleanupImage(err)
	}
	tr := tar.NewReader(tarFile)
	header, err := tr.Next()
	if err != nil || header.Name != "manifest.json" {
		_ = tarFile.Close()
		_ = conn.Close()
		return cleanupImage(core.NewError(core.ErrorCodeArtifactCorrupt, op, "logical bundle manifest member is missing or unordered", false))
	}
	manifestBytes, err := io.ReadAll(tr)
	if err != nil {
		_ = tarFile.Close()
		_ = conn.Close()
		return cleanupImage(err)
	}
	var manifest logicalBundleManifest
	if err := core.UnmarshalCanonical(manifestBytes, &manifest); err != nil || manifest.Format != "tdbtar1" {
		_ = tarFile.Close()
		_ = conn.Close()
		return cleanupImage(core.NewError(core.ErrorCodeArtifactFormatUnsupported, op, "logical bundle manifest is malformed", false))
	}

	insertedTotal := int64(0)
	for index, table := range manifest.Tables {
		expectedMember := fmt.Sprintf("tables/%06d.csv", index+1)
		header, err := tr.Next()
		if err != nil || header.Name != expectedMember || table.Member != expectedMember {
			_ = tarFile.Close()
			_ = conn.Close()
			return cleanupImage(core.NewError(core.ErrorCodeArtifactCorrupt, op, "logical bundle table member is missing or unordered", false))
		}
		if strings.TrimSpace(table.SchemaSQL) == "" {
			_ = tarFile.Close()
			_ = conn.Close()
			return cleanupImage(core.NewError(core.ErrorCodeArtifactFormatUnsupported, op, "logical bundle table schema is empty", false))
		}
		if _, err := conn.ExecContext(ctx, table.SchemaSQL); err != nil {
			_ = tarFile.Close()
			_ = conn.Close()
			return cleanupImage(classifyDriverError(op+".schema", err))
		}
		quotedTable, err := QuoteSQLiteIdentifier(table.Table)
		if err != nil {
			_ = tarFile.Close()
			_ = conn.Close()
			return cleanupImage(err)
		}
		columnTypes := make(map[string]string)
		typeRows, err := conn.QueryContext(ctx, "SELECT name,type FROM pragma_table_info("+quoteSQLiteString(table.Table)+") ORDER BY cid")
		if err != nil {
			_ = tarFile.Close()
			_ = conn.Close()
			return cleanupImage(classifyDriverError(op+".types", err))
		}
		for typeRows.Next() {
			var name, typ string
			if err := typeRows.Scan(&name, &typ); err != nil {
				_ = typeRows.Close()
				_ = tarFile.Close()
				_ = conn.Close()
				return cleanupImage(err)
			}
			columnTypes[name] = typ
		}
		if err := typeRows.Close(); err != nil {
			_ = tarFile.Close()
			_ = conn.Close()
			return cleanupImage(err)
		}

		// Hash the exact raw CSV member bytes while the canonical parser consumes
		// them. The manifest digest is transport/member evidence, not a semantic
		// checksum over decoded SQLite values.
		memberHash := sha256.New()
		reader := newLogicalCSVReader(io.TeeReader(tr, memberHash))
		headerRecord, err := reader.Read()
		if err != nil {
			_ = tarFile.Close()
			_ = conn.Close()
			return cleanupImage(core.NewError(core.ErrorCodeArtifactCorrupt, op, "logical bundle table CSV header is missing", false))
		}
		columns := make([]string, len(headerRecord))
		for i, field := range headerRecord {
			if !field.quoted {
				_ = tarFile.Close()
				_ = conn.Close()
				return cleanupImage(core.NewError(core.ErrorCodeArtifactCorrupt, op, "logical bundle CSV header field is not quoted text", false))
			}
			columns[i] = field.text
		}
		quotedColumns := make([]string, len(columns))
		placeholders := make([]string, len(columns))
		for i, column := range columns {
			if _, ok := columnTypes[column]; !ok {
				_ = tarFile.Close()
				_ = conn.Close()
				return cleanupImage(core.NewError(core.ErrorCodeArtifactCorrupt, op, "logical bundle CSV column is absent from schema", false))
			}
			quotedColumns[i], err = QuoteSQLiteIdentifier(column)
			if err != nil {
				_ = tarFile.Close()
				_ = conn.Close()
				return cleanupImage(err)
			}
			placeholders[i] = "?"
		}
		insertSQL := "INSERT INTO " + quotedTable + "(" + strings.Join(quotedColumns, ",") + ") VALUES(" + strings.Join(placeholders, ",") + ")"
		var inserted int64
		for {
			record, err := reader.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				_ = tarFile.Close()
				_ = conn.Close()
				return cleanupImage(core.NewError(core.ErrorCodeArtifactCorrupt, op, "logical bundle table CSV is malformed", false))
			}
			if len(record) != len(columns) {
				_ = tarFile.Close()
				_ = conn.Close()
				return cleanupImage(core.NewError(core.ErrorCodeArtifactCorrupt, op, "logical bundle CSV row width mismatch", false))
			}
			values := make([]any, len(record))
			for i, field := range record {
				values[i], err = decodeLogicalCSVValue(field)
				if err != nil {
					_ = tarFile.Close()
					_ = conn.Close()
					return cleanupImage(core.NewError(core.ErrorCodeArtifactCorrupt, op, "logical bundle CSV scalar lexical form is invalid", false))
				}
			}
			if _, err := conn.ExecContext(ctx, insertSQL, values...); err != nil {
				_ = tarFile.Close()
				_ = conn.Close()
				return cleanupImage(classifyDriverError(op+".insert", err))
			}
			inserted++
		}
		if inserted != int64(table.RowCount) {
			_ = tarFile.Close()
			_ = conn.Close()
			return cleanupImage(core.NewError(core.ErrorCodeArtifactCorrupt, op, "logical bundle row-count evidence mismatch", false))
		}
		if hex.EncodeToString(memberHash.Sum(nil)) != table.Sha256 {
			_ = tarFile.Close()
			_ = conn.Close()
			return cleanupImage(core.NewError(core.ErrorCodeArtifactCorrupt, op, "logical bundle row checksum evidence mismatch", false))
		}
		insertedTotal += inserted
	}
	if _, err := tr.Next(); err != io.EOF {
		_ = tarFile.Close()
		_ = conn.Close()
		return cleanupImage(core.NewError(core.ErrorCodeArtifactCorrupt, op, "logical bundle has unexpected trailing members", false))
	}
	if err := tarFile.Close(); err != nil {
		_ = conn.Close()
		return cleanupImage(err)
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		_ = conn.Close()
		return cleanupImage(classifyDriverError(op+".commit", err))
	}
	committed = true
	if err := conn.Close(); err != nil {
		return cleanupImage(err)
	}
	if err := db.Close(); err != nil {
		return err
	}
	_, _, _, err = FinalizeStagedSQLiteImage(ctx, targetPath, cfg, &identity, IntegrityQuick)
	return err
}

func firstNonNil(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
