package postgres

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// QueryTableSecurityReport is catalog evidence for one tenant-owned table.
type QueryTableSecurityReport struct {
	Schema             string   `json:"schema"`
	Table              string   `json:"table"`
	TenantKeyColumn    string   `json:"tenantKeyColumn"`
	RowSecurityEnabled bool     `json:"rowSecurityEnabled"`
	RowSecurityForced  bool     `json:"rowSecurityForced"`
	PolicyPresent      bool     `json:"policyPresent"`
	PolicyForRuntime   bool     `json:"policyForRuntime"`
	RuntimePolicyCount int      `json:"runtimePolicyCount"`
	UsingExpression    string   `json:"usingExpression,omitempty"`
	CheckExpression    string   `json:"checkExpression,omitempty"`
	TenantIndexPresent bool     `json:"tenantIndexPresent"`
	Owner              string   `json:"owner,omitempty"`
	Findings           []string `json:"findings,omitempty"`
}

// RLSVerificationReport is privacy-safe catalog evidence. It contains object
// names and normalized policy shape, never rows or tenant key values.
type RLSVerificationReport struct {
	Tables   []QueryTableSecurityReport `json:"tables"`
	Findings []string                   `json:"findings,omitempty"`
}

func (r RLSVerificationReport) OK() bool { return len(r.Findings) == 0 }

func inventoryTenantTables(inventory core.TenantDataInventory, includeShared bool) ([]core.TenantDataInventoryTable, error) {
	if err := inventory.Validate(); err != nil {
		return nil, err
	}
	if len(inventory.Tables) == 0 {
		return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, "postgres.inventory", "tenant data inventory contains no tables", false)
	}
	tables := make([]core.TenantDataInventoryTable, 0, len(inventory.Tables))
	for _, table := range inventory.Tables {
		if err := table.Validate(); err != nil {
			return nil, err
		}
		if table.Ownership == core.InventoryOwnershipTenant || (includeShared && table.Ownership == core.InventoryOwnershipSharedReference) {
			tables = append(tables, table)
		}
	}
	if len(tables) == 0 {
		return nil, core.NewError(core.ErrorCodePrivacyInventoryMissing, "postgres.inventory", "tenant data inventory contains no tenant-owned tables", false)
	}
	sort.Slice(tables, func(i, j int) bool { return tables[i].Table < tables[j].Table })
	return tables, nil
}

// enforceQueryTableSecurity applies the mandatory database-enforced RLS shape.
// It is intentionally idempotent so migrator-owned enforcement may run after
// schema-reconciler convergence even when a dialect version does not render the
// complete tenant-db policy profile.
func (cp *ControlPlane) enforceQueryTableSecurity(ctx context.Context, inventory core.TenantDataInventory) error {
	op := "postgres.rls.enforce"
	tables, err := inventoryTenantTables(inventory, false)
	if err != nil {
		return err
	}
	conn, err := cp.cluster.migrator.pool.Acquire(ctx)
	if err != nil {
		return classifyPGError(op, err)
	}
	defer conn.Release()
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
	if _, err := tx.Exec(ctx, "SET LOCAL ROLE tenantdb_owner"); err != nil {
		return classifyPGError(op, err)
	}
	for _, inventoryTable := range tables {
		schema, table, err := splitInventoryTable("public", inventoryTable.Table)
		if err != nil {
			return err
		}
		qualified, err := QuoteQualifiedIdentifier(schema, table)
		if err != nil {
			return err
		}
		tenantColumn, err := QuoteIdentifier(inventoryTable.TenantKeyColumn)
		if err != nil {
			return err
		}
		statements := []string{
			"ALTER TABLE " + qualified + " ENABLE ROW LEVEL SECURITY",
			"ALTER TABLE " + qualified + " FORCE ROW LEVEL SECURITY",
			"DROP POLICY IF EXISTS tenant_isolation ON " + qualified,
			"CREATE POLICY tenant_isolation ON " + qualified + " FOR ALL TO tenantdb_runtime USING (" + tenantColumn + " = nullif(current_setting('tenantdb.tenant_key', true), '')::uuid) WITH CHECK (" + tenantColumn + " = nullif(current_setting('tenantdb.tenant_key', true), '')::uuid)",
			"GRANT SELECT, INSERT, UPDATE, DELETE ON " + qualified + " TO tenantdb_runtime",
			"GRANT SELECT, INSERT, UPDATE, DELETE ON " + qualified + " TO tenantdb_control",
			"REVOKE TRUNCATE, REFERENCES, TRIGGER ON " + qualified + " FROM tenantdb_runtime",
			"REVOKE TRUNCATE ON " + qualified + " FROM tenantdb_control",
		}
		for _, statement := range statements {
			if _, err := tx.Exec(ctx, statement); err != nil {
				return classifyPGError(op, err)
			}
		}
		indexName, err := QuoteIdentifier(deterministicIndexName(schema, table, inventoryTable.TenantKeyColumn))
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "CREATE INDEX IF NOT EXISTS "+indexName+" ON "+qualified+" ("+tenantColumn+")"); err != nil {
			return classifyPGError(op, err)
		}
		// Identity/serial sequences are granted narrowly when PostgreSQL reports
		// an ownership dependency for a table column. Arbitrary shared sequences
		// require explicit reviewed migration grants rather than blanket access.
		rows, err := tx.Query(ctx, `SELECT a.attname, pg_get_serial_sequence(format('%I.%I', n.nspname, c.relname), a.attname)
			FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			JOIN pg_attribute a ON a.attrelid = c.oid
			WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped`, schema, table)
		if err != nil {
			return classifyPGError(op, err)
		}
		sequences := []string{}
		for rows.Next() {
			var column string
			var sequence *string
			if err := rows.Scan(&column, &sequence); err != nil {
				rows.Close()
				return classifyPGError(op, err)
			}
			if sequence != nil && *sequence != "" {
				sequences = append(sequences, *sequence)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return classifyPGError(op, err)
		}
		for _, sequence := range sequences {
			parts := strings.Split(sequence, ".")
			if len(parts) != 2 {
				continue
			}
			quotedSequence, err := QuoteQualifiedIdentifier(strings.Trim(parts[0], `"`), strings.Trim(parts[1], `"`))
			if err != nil {
				return err
			}
			for _, role := range []string{"tenantdb_runtime", "tenantdb_control"} {
				if _, err := tx.Exec(ctx, "GRANT SELECT, USAGE ON SEQUENCE "+quotedSequence+" TO "+role); err != nil {
					return classifyPGError(op, err)
				}
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return classifyPGError(op, err)
	}
	committed = true
	return nil
}

var whitespacePattern = regexp.MustCompile(`\s+`)

func normalizePolicyExpression(expression string) string {
	// pg_get_expr already deparse-normalizes the expression tree. Canonical
	// comparison then removes only insignificant whitespace outside string
	// literals and quoted identifiers; it does not perform substring matching.
	var out strings.Builder
	inSingle, inDouble := false, false
	for i := 0; i < len(expression); i++ {
		c := expression[i]
		if inSingle {
			out.WriteByte(c)
			if c == '\'' {
				if i+1 < len(expression) && expression[i+1] == '\'' {
					i++
					out.WriteByte(expression[i])
				} else {
					inSingle = false
				}
			}
			continue
		}
		if inDouble {
			out.WriteByte(c)
			if c == '"' {
				if i+1 < len(expression) && expression[i+1] == '"' {
					i++
					out.WriteByte(expression[i])
				} else {
					inDouble = false
				}
			}
			continue
		}
		switch c {
		case '\'':
			inSingle = true
			out.WriteByte(c)
		case '"':
			inDouble = true
			out.WriteByte(c)
		case ' ', '\t', '\r', '\n':
			// insignificant SQL whitespace
		default:
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			out.WriteByte(c)
		}
	}
	return out.String()
}

func canonicalTenantPolicyExpression(columnRef string) string {
	return normalizePolicyExpression("(" + columnRef + " = (NULLIF(current_setting('tenantdb.tenant_key'::text, true), ''::text))::uuid)")
}

// VerifyRLS independently inspects pg_class/pg_policy/pg_index after migration.
// Any drift is a MIGRATION_FAILED activation/reconciliation error rather than a
// warning because QUERY-mode isolation is database-enforced by default.
func (cp *ControlPlane) VerifyRLS(ctx context.Context, inventory core.TenantDataInventory) (*RLSVerificationReport, error) {
	op := "postgres.rls.verify"
	tables, err := inventoryTenantTables(inventory, false)
	if err != nil {
		return nil, err
	}
	report := &RLSVerificationReport{Tables: make([]QueryTableSecurityReport, 0, len(tables))}
	for _, inventoryTable := range tables {
		schema, table, err := splitInventoryTable("public", inventoryTable.Table)
		if err != nil {
			return nil, err
		}
		entry := QueryTableSecurityReport{Schema: schema, Table: table, TenantKeyColumn: inventoryTable.TenantKeyColumn}
		var relrow, relforce bool
		var tenantType string
		err = cp.cluster.control.pool.QueryRow(ctx, `SELECT c.relrowsecurity, c.relforcerowsecurity,
			(SELECT a.atttypid::regtype::text FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attname = $3 AND NOT a.attisdropped)
			FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r','p')`, schema, table, inventoryTable.TenantKeyColumn).Scan(&relrow, &relforce, &tenantType)
		if err != nil {
			entry.Findings = append(entry.Findings, "tenant-owned table or uuid tenant key column is missing")
			report.Tables = append(report.Tables, entry)
			report.Findings = append(report.Findings, schema+"."+table+": missing")
			continue
		}
		entry.RowSecurityEnabled = relrow
		entry.RowSecurityForced = relforce
		if tenantType != "uuid" {
			entry.Findings = append(entry.Findings, "tenant key column is not uuid")
		}
		if !relrow {
			entry.Findings = append(entry.Findings, "ROW LEVEL SECURITY is not enabled")
		}
		if !relforce {
			entry.Findings = append(entry.Findings, "FORCE ROW LEVEL SECURITY is not enabled")
		}
		var owner string
		if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT pg_get_userbyid(c.relowner) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2`, schema, table).Scan(&owner); err == nil {
			entry.Owner = owner
			if owner != "tenantdb_owner" {
				entry.Findings = append(entry.Findings, "tenant table is not owned by tenantdb_owner")
			}
		}
		var columnRef string
		if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT format('%I', $1::text)`, inventoryTable.TenantKeyColumn).Scan(&columnRef); err != nil {
			return nil, classifyPGError(op, err)
		}
		expectedExpression := canonicalTenantPolicyExpression(columnRef)
		policyRows, err := cp.cluster.control.pool.Query(ctx, `SELECT policyname, permissive, roles, cmd, coalesce(qual,''), with_check
			FROM pg_policies WHERE schemaname=$1 AND tablename=$2 ORDER BY policyname`, schema, table)
		if err != nil {
			return nil, classifyPGError(op, err)
		}
		type policyFact struct {
			name, permissive, cmd, qual string
			check                       *string
			roles                       []string
		}
		policies := []policyFact{}
		for policyRows.Next() {
			var fact policyFact
			if err := policyRows.Scan(&fact.name, &fact.permissive, &fact.roles, &fact.cmd, &fact.qual, &fact.check); err != nil {
				policyRows.Close()
				return nil, classifyPGError(op, err)
			}
			policies = append(policies, fact)
		}
		policyRows.Close()
		if err := policyRows.Err(); err != nil {
			return nil, classifyPGError(op, err)
		}
		canonical := (*policyFact)(nil)
		runtimeApplicable := 0
		for i := range policies {
			fact := &policies[i]
			applies := false
			for _, role := range fact.roles {
				if role == "tenantdb_runtime" || role == "public" {
					applies = true
				}
			}
			if !applies {
				continue
			}
			runtimeApplicable++
			if fact.name == "tenant_isolation" {
				copyFact := *fact
				canonical = &copyFact
				continue
			}
			entry.Findings = append(entry.Findings, "additional runtime/PUBLIC policy "+fact.name+" is forbidden")
		}
		entry.RuntimePolicyCount = runtimeApplicable
		if canonical == nil {
			entry.Findings = append(entry.Findings, "tenant_isolation policy is missing")
		} else {
			entry.PolicyPresent = true
			entry.UsingExpression = normalizePolicyExpression(canonical.qual)
			if canonical.check != nil {
				entry.CheckExpression = normalizePolicyExpression(*canonical.check)
			}
			roleOK := len(canonical.roles) == 1 && canonical.roles[0] == "tenantdb_runtime"
			entry.PolicyForRuntime = roleOK
			if !roleOK || canonical.cmd != "ALL" {
				entry.Findings = append(entry.Findings, "tenant_isolation policy is not exactly FOR ALL TO tenantdb_runtime")
			}
			if canonical.permissive != "PERMISSIVE" {
				entry.Findings = append(entry.Findings, "tenant_isolation policy has an unrecognized permissive/restrictive shape")
			}
			if canonical.check == nil || entry.CheckExpression == "" {
				entry.Findings = append(entry.Findings, "tenant_isolation policy is missing WITH CHECK")
			}
			if entry.UsingExpression != expectedExpression || entry.CheckExpression != expectedExpression {
				entry.Findings = append(entry.Findings, "tenant_isolation policy expression differs from the canonical tenant predicate")
			}
			if runtimeApplicable != 1 {
				entry.Findings = append(entry.Findings, "runtime-effective policy set must contain exactly the canonical tenant isolation policy")
			}
		}
		var indexExists bool
		if err := cp.cluster.control.pool.QueryRow(ctx, `SELECT EXISTS(
			SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			JOIN pg_index i ON i.indrelid = c.oid
			JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = i.indkey[0]
			WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3
		)`, schema, table, inventoryTable.TenantKeyColumn).Scan(&indexExists); err != nil {
			return nil, classifyPGError(op, err)
		}
		entry.TenantIndexPresent = indexExists
		if !indexExists {
			entry.Findings = append(entry.Findings, "no index has the tenant key as its first column")
		}
		if len(entry.Findings) != 0 {
			for _, finding := range entry.Findings {
				report.Findings = append(report.Findings, schema+"."+table+": "+finding)
			}
		}
		report.Tables = append(report.Tables, entry)
	}
	if len(report.Findings) != 0 {
		cp.cluster.runtime.metrics.RLSVerificationFailures.Add(1)
		return report, core.NewError(core.ErrorCodeMigrationFailed, op, "PostgreSQL RLS verification failed", false)
	}
	return report, nil
}

func printReportFindings(report *RLSVerificationReport) string {
	if report == nil {
		return ""
	}
	return fmt.Sprint(report.Findings)
}
