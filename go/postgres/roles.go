package postgres

import (
	"context"
	"fmt"
	"strings"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// RoleMigrationStatements is the reviewed least-privilege role/grant template.
// It intentionally contains no passwords or secrets; credential issuance is a
// deployment-secret concern outside immutable schema migration evidence.
func RoleMigrationStatements() []string {
	roles := []struct {
		name   string
		login  string
		bypass string
	}{
		{"tenantdb_admin", "NOLOGIN", "NOBYPASSRLS"},
		{"tenantdb_owner", "NOLOGIN", "NOBYPASSRLS"},
		{"tenantdb_migrator", "LOGIN", "NOBYPASSRLS"},
		{"tenantdb_runtime", "LOGIN", "NOBYPASSRLS"},
		{"tenantdb_control", "LOGIN", "BYPASSRLS"},
		{"tenantdb_auditor", "LOGIN", "NOBYPASSRLS"},
	}
	statements := make([]string, 0, len(roles)*2+11)
	for _, role := range roles {
		statements = append(statements,
			fmt.Sprintf("DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '%s') THEN EXECUTE 'CREATE ROLE %s %s'; END IF; END $$", role.name, role.name, role.login),
			fmt.Sprintf("ALTER ROLE %s NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION %s %s", role.name, role.bypass, role.login),
		)
	}
	statements = append(statements,
		"GRANT tenantdb_owner TO tenantdb_migrator",
		"GRANT pg_signal_backend TO tenantdb_control",
		"GRANT pg_read_all_stats TO tenantdb_admin",
		"REVOKE tenantdb_owner FROM tenantdb_runtime",
		"REVOKE tenantdb_migrator FROM tenantdb_runtime",
		"REVOKE tenantdb_control FROM tenantdb_runtime",
		"REVOKE tenantdb_admin FROM tenantdb_runtime",
		"REVOKE tenantdb_runtime FROM tenantdb_control",
		"REVOKE tenantdb_runtime FROM tenantdb_migrator",
		"GRANT CREATE, USAGE ON SCHEMA public TO tenantdb_owner",
		"GRANT USAGE ON SCHEMA public TO tenantdb_runtime, tenantdb_control",
	)
	return statements
}

// ApplyRoleMigration applies the role template using an operator/admin
// connection. It is deliberately separate from tenant runtime startup.
func ApplyRoleMigration(ctx context.Context, adminURL string) error {
	conn, err := connectDirect(ctx, adminURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	for _, statement := range RoleMigrationStatements() {
		if _, err := conn.Exec(ctx, statement); err != nil {
			return classifyPGError("postgres.roles.apply", err)
		}
	}
	var databaseName string
	if err := conn.QueryRow(ctx, "SELECT current_database()").Scan(&databaseName); err != nil {
		return classifyPGError("postgres.roles.apply", err)
	}
	quotedDatabase, err := QuoteIdentifier(databaseName)
	if err != nil {
		return err
	}
	if _, err := conn.Exec(ctx, "GRANT CREATE ON DATABASE "+quotedDatabase+" TO tenantdb_migrator, tenantdb_owner, tenantdb_control"); err != nil {
		return classifyPGError("postgres.roles.apply", err)
	}
	return nil
}

// RolePrivilegeSet is the privacy-safe boolean privilege evidence for one
// control table and role.
type RolePrivilegeSet struct {
	Select bool `json:"select"`
	Insert bool `json:"insert"`
	Update bool `json:"update"`
	Delete bool `json:"delete"`
}

// RoleVerificationReport is privacy-safe evidence about the canonical matrix.
type RoleVerificationReport struct {
	RolesPresent                 []string         `json:"rolesPresent"`
	Findings                     []string         `json:"findings,omitempty"`
	MigratorInheritsOwner        bool             `json:"migratorInheritsOwner"`
	RuntimeLifecyclePrivileges   RolePrivilegeSet `json:"runtimeLifecyclePrivileges"`
	RuntimeSchemaStatePrivileges RolePrivilegeSet `json:"runtimeSchemaStatePrivileges"`
}

func (r RoleVerificationReport) OK() bool { return len(r.Findings) == 0 }

// VerifyRolesAndGrants proves canonical role attributes, membership isolation,
// and the portions of the control-table grant matrix that are security-critical
// for strict admission and migration scheduling.
func (c *Cluster) VerifyRolesAndGrants(ctx context.Context) (*RoleVerificationReport, error) {
	op := "postgres.roles.verify"
	if err := c.validateOpen(op); err != nil {
		return nil, err
	}
	report := &RoleVerificationReport{}
	expected := map[string]struct {
		login  bool
		bypass bool
	}{
		"tenantdb_admin":    {login: false, bypass: false},
		"tenantdb_owner":    {login: false, bypass: false},
		"tenantdb_migrator": {login: true, bypass: false},
		"tenantdb_runtime":  {login: true, bypass: false},
		"tenantdb_control":  {login: true, bypass: true},
		"tenantdb_auditor":  {login: true, bypass: false},
	}
	rows, err := c.control.pool.Query(ctx, `SELECT rolname, rolcanlogin, rolsuper, rolbypassrls FROM pg_roles WHERE rolname = ANY($1::text[])`, []string{"tenantdb_admin", "tenantdb_owner", "tenantdb_migrator", "tenantdb_runtime", "tenantdb_control", "tenantdb_auditor"})
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	seen := map[string]bool{}
	for rows.Next() {
		var name string
		var login, super, bypass bool
		if err := rows.Scan(&name, &login, &super, &bypass); err != nil {
			rows.Close()
			return nil, classifyPGError(op, err)
		}
		seen[name] = true
		report.RolesPresent = append(report.RolesPresent, name)
		want := expected[name]
		if login != want.login {
			report.Findings = append(report.Findings, name+": login attribute mismatch")
		}
		if super {
			report.Findings = append(report.Findings, name+": superuser attribute is forbidden")
		}
		if bypass != want.bypass {
			report.Findings = append(report.Findings, name+": BYPASSRLS attribute mismatch")
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, classifyPGError(op, err)
	}
	for name := range expected {
		if !seen[name] {
			report.Findings = append(report.Findings, name+": role missing")
		}
	}
	membershipChecks := []struct{ member, parent string }{
		{"tenantdb_runtime", "tenantdb_control"},
		{"tenantdb_runtime", "tenantdb_owner"},
		{"tenantdb_runtime", "tenantdb_migrator"},
		{"tenantdb_runtime", "tenantdb_admin"},
		{"tenantdb_control", "tenantdb_runtime"},
		{"tenantdb_migrator", "tenantdb_runtime"},
	}
	for _, check := range membershipChecks {
		var isMember bool
		if err := c.control.pool.QueryRow(ctx, "SELECT pg_has_role($1::text, $2::text, 'MEMBER')", check.member, check.parent).Scan(&isMember); err != nil {
			return nil, classifyPGError(op, err)
		}
		if isMember {
			report.Findings = append(report.Findings, check.member+": forbidden membership in "+check.parent)
		}
	}
	var migratorOwner bool
	if err := c.control.pool.QueryRow(ctx, "SELECT pg_has_role('tenantdb_migrator', 'tenantdb_owner', 'MEMBER')").Scan(&migratorOwner); err != nil {
		return nil, classifyPGError(op, err)
	}
	report.MigratorInheritsOwner = migratorOwner
	if !migratorOwner {
		report.Findings = append(report.Findings, "tenantdb_migrator: missing controlled tenantdb_owner inheritance")
	}
	tableChecks := []struct {
		role, table, privileges string
		want                    bool
	}{
		{"tenantdb_runtime", "tenantdb_control.tenant_lifecycle", "SELECT", true},
		{"tenantdb_runtime", "tenantdb_control.tenant_lifecycle", "UPDATE", false},
		{"tenantdb_runtime", "tenantdb_control.tenant_lifecycle", "INSERT", false},
		{"tenantdb_runtime", "tenantdb_control.tenant_lifecycle", "DELETE", false},
		{"tenantdb_runtime", "tenantdb_control.tenant_schema_state", "SELECT", false},
		{"tenantdb_runtime", "tenantdb_control.tenant_schema_state", "INSERT", false},
		{"tenantdb_runtime", "tenantdb_control.tenant_schema_state", "UPDATE", false},
		{"tenantdb_runtime", "tenantdb_control.tenant_schema_state", "DELETE", false},
		{"tenantdb_migrator", "tenantdb_control.tenant_schema_state", "SELECT", true},
		{"tenantdb_migrator", "tenantdb_control.tenant_schema_state", "INSERT", true},
		{"tenantdb_migrator", "tenantdb_control.tenant_schema_state", "UPDATE", true},
		{"tenantdb_control", "tenantdb_control.tenant_lifecycle", "UPDATE", true},
	}
	for _, check := range tableChecks {
		var has bool
		if err := c.control.pool.QueryRow(ctx, "SELECT has_table_privilege($1::text, $2::text, $3::text)", check.role, check.table, check.privileges).Scan(&has); err != nil {
			return nil, classifyPGError(op, err)
		}
		if check.role == "tenantdb_runtime" {
			target := &report.RuntimeSchemaStatePrivileges
			if check.table == "tenantdb_control.tenant_lifecycle" {
				target = &report.RuntimeLifecyclePrivileges
			}
			switch check.privileges {
			case "SELECT":
				target.Select = has
			case "INSERT":
				target.Insert = has
			case "UPDATE":
				target.Update = has
			case "DELETE":
				target.Delete = has
			}
		}
		if has != check.want {
			report.Findings = append(report.Findings, check.role+": privilege "+check.privileges+" mismatch on "+check.table)
		}
	}
	var controlObjects int
	if err := c.control.pool.QueryRow(ctx, `SELECT count(*) FROM pg_class cls JOIN pg_namespace nsp ON nsp.oid=cls.relnamespace
		WHERE nsp.nspname='tenantdb_control' AND cls.relkind IN ('r','v') AND pg_get_userbyid(cls.relowner) <> 'tenantdb_admin'`).Scan(&controlObjects); err != nil {
		return nil, classifyPGError(op, err)
	}
	if controlObjects != 0 {
		report.Findings = append(report.Findings, "tenantdb_control contains objects not owned by tenantdb_admin")
	}
	approved := map[string]bool{"plpgsql": true}
	for _, extension := range c.config.ApprovedExtensions {
		approved[extension] = true
	}
	extensionRows, err := c.control.pool.Query(ctx, `SELECT e.extname,pg_get_userbyid(e.extowner),e.extversion FROM pg_extension e ORDER BY e.extname`)
	if err != nil {
		return nil, classifyPGError(op, err)
	}
	for extensionRows.Next() {
		var name, owner, version string
		if err := extensionRows.Scan(&name, &owner, &version); err != nil {
			extensionRows.Close()
			return nil, err
		}
		if !approved[name] {
			report.Findings = append(report.Findings, "extension "+name+": not in the centrally approved extension policy")
		}
		if owner == "tenantdb_runtime" || owner == "tenantdb_control" {
			report.Findings = append(report.Findings, "extension "+name+": forbidden mutable-role ownership")
		}
		if version == "" {
			report.Findings = append(report.Findings, "extension "+name+": missing immutable version evidence")
		}
	}
	extensionRows.Close()
	var unsafeShared int
	if err := c.control.pool.QueryRow(ctx, `SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='public' AND p.prosecdef AND pg_get_userbyid(p.proowner)<>'tenantdb_owner'`).Scan(&unsafeShared); err != nil {
		return nil, classifyPGError(op, err)
	}
	if unsafeShared != 0 {
		report.Findings = append(report.Findings, "public schema contains unaudited SECURITY DEFINER functions not owned by tenantdb_owner")
	}
	var unsafeSharedObjects int
	if err := c.control.pool.QueryRow(ctx, `SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('S','v','m') AND pg_get_userbyid(c.relowner) IN ('tenantdb_runtime','tenantdb_control')`).Scan(&unsafeSharedObjects); err != nil {
		return nil, classifyPGError(op, err)
	}
	if unsafeSharedObjects != 0 {
		report.Findings = append(report.Findings, "public schema contains shared objects owned by mutable runtime/control roles")
	}
	if len(report.Findings) != 0 {
		return report, core.NewError(core.ErrorCodeMigrationFailed, op, "PostgreSQL role/grant verification failed: "+strings.Join(report.Findings, "; "), false)
	}
	return report, nil
}
