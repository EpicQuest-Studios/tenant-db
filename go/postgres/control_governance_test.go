package postgres

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestObservedConnectionUtilizationGovernanceCatalog pins the complete reviewed
// security-definer shape of the connection-budget helper. The function is owned
// by the canonical tenantdb_admin governance role (never by a mutable tenantdb
// runtime role or an operator-dependent bootstrap user) because pg_stat_activity
// fleet visibility is intentionally mediated through this one narrow aggregate projection.
func TestObservedConnectionUtilizationGovernanceCatalog(t *testing.T) {
	base := testPGURL(t)
	bootstrapPostgresTestCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())

	var bootstrapOwner string
	if err := conn.QueryRow(ctx, `SELECT current_user`).Scan(&bootstrapOwner); err != nil {
		t.Fatal(err)
	}
	for _, mutable := range []string{"tenantdb_runtime", "tenantdb_control", "tenantdb_migrator", "tenantdb_owner", "tenantdb_admin", "tenantdb_auditor"} {
		if bootstrapOwner == mutable {
			t.Fatalf("test bootstrap role must be an out-of-band operator, got mutable reviewed role %q", mutable)
		}
	}
	var adminReadAllStats bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS(
		SELECT 1 FROM pg_auth_members membership
		JOIN pg_roles member ON member.oid=membership.member
		JOIN pg_roles parent ON parent.oid=membership.roleid
		WHERE member.rolname='tenantdb_admin' AND parent.rolname='pg_read_all_stats'
	)`).Scan(&adminReadAllStats); err != nil {
		t.Fatal(err)
	}
	if !adminReadAllStats {
		t.Fatal("tenantdb_admin lacks exact pg_read_all_stats role grant required by the canonical security-definer owner")
	}

	var owner, language, volatility, identityArgs string
	var securityDefiner bool
	var config []string
	if err := conn.QueryRow(ctx, `SELECT pg_get_userbyid(p.proowner),p.prosecdef,coalesce(p.proconfig,'{}'::text[]),l.lanname,p.provolatile::text,pg_get_function_identity_arguments(p.oid)
		FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
		WHERE n.nspname='tenantdb_control' AND p.proname='observed_connection_utilization'`).Scan(&owner, &securityDefiner, &config, &language, &volatility, &identityArgs); err != nil {
		t.Fatalf("read observed_connection_utilization catalog row: %v", err)
	}
	if owner != "tenantdb_admin" {
		t.Fatalf("observed_connection_utilization owner=%q, want canonical tenantdb_admin", owner)
	}
	if !securityDefiner {
		t.Fatal("observed_connection_utilization is not SECURITY DEFINER")
	}
	if language != "sql" || volatility != "s" || identityArgs != "" {
		t.Fatalf("unexpected function shape language=%q volatility=%q identityArgs=%q", language, volatility, identityArgs)
	}
	if len(config) != 1 {
		t.Fatalf("observed_connection_utilization config entries=%v, want exactly one search_path entry", config)
	}
	value, ok := strings.CutPrefix(config[0], "search_path=")
	if !ok {
		t.Fatalf("observed_connection_utilization config=%v, want search_path entry", config)
	}
	pathParts := strings.Split(value, ",")
	for i := range pathParts {
		pathParts[i] = strings.TrimSpace(pathParts[i])
	}
	if strings.Join(pathParts, ",") != "tenantdb_control,pg_catalog" {
		t.Fatalf("observed_connection_utilization search_path=%q, want tenantdb_control,pg_catalog", value)
	}

	type functionGrant struct {
		grantee   string
		privilege string
		grantable bool
	}
	rows, err := conn.Query(ctx, `SELECT CASE WHEN acl.grantee=0 THEN 'PUBLIC' ELSE grantee.rolname END,acl.privilege_type,acl.is_grantable
		FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace CROSS JOIN LATERAL aclexplode(p.proacl) acl
		LEFT JOIN pg_roles grantee ON grantee.oid=acl.grantee
		WHERE n.nspname='tenantdb_control' AND p.proname='observed_connection_utilization'
		ORDER BY 1,2`)
	if err != nil {
		t.Fatalf("read observed_connection_utilization ACL: %v", err)
	}
	defer rows.Close()
	actualGrants := map[string]bool{}
	for rows.Next() {
		var grant functionGrant
		if err := rows.Scan(&grant.grantee, &grant.privilege, &grant.grantable); err != nil {
			t.Fatal(err)
		}
		actualGrants[grant.grantee+"/"+grant.privilege] = grant.grantable
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	expectedGrantees := []string{"tenantdb_admin", "tenantdb_runtime", "tenantdb_control", "tenantdb_migrator"}
	if len(actualGrants) != len(expectedGrantees) {
		t.Fatalf("observed_connection_utilization ACL entries=%v, want exactly %d entries", actualGrants, len(expectedGrantees))
	}
	for _, grantee := range expectedGrantees {
		grantable, present := actualGrants[grantee+"/EXECUTE"]
		if !present || grantable {
			t.Fatalf("observed_connection_utilization grant for %s missing or grantable: acl=%v", grantee, actualGrants)
		}
	}
	for key := range actualGrants {
		grantee, _, _ := strings.Cut(key, "/")
		if grantee == "PUBLIC" || !containsString(expectedGrantees, grantee) {
			t.Fatalf("unexpected observed_connection_utilization grant %s in acl=%v", key, actualGrants)
		}
	}

	securityDefinerRows, err := conn.Query(ctx, `SELECT n.nspname,p.proname,pg_get_function_identity_arguments(p.oid),pg_get_userbyid(p.proowner)
		FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
		WHERE p.prosecdef AND n.nspname NOT IN ('pg_catalog','information_schema')
		ORDER BY 1,2`)
	if err != nil {
		t.Fatalf("scan security-definer catalog: %v", err)
	}
	defer securityDefinerRows.Close()
	securityDefiners := []string{}
	for securityDefinerRows.Next() {
		var schema, name, args, functionOwner string
		if err := securityDefinerRows.Scan(&schema, &name, &args, &functionOwner); err != nil {
			t.Fatal(err)
		}
		securityDefiners = append(securityDefiners, fmt.Sprintf("%s.%s(%s) owner=%s", schema, name, args, functionOwner))
	}
	if err := securityDefinerRows.Err(); err != nil {
		t.Fatal(err)
	}
	expectedSecurityDefiner := "tenantdb_control.observed_connection_utilization() owner=tenantdb_admin"
	if len(securityDefiners) != 1 || securityDefiners[0] != expectedSecurityDefiner {
		sort.Strings(securityDefiners)
		t.Fatalf("unexpected SECURITY DEFINER allowlist drift: got %v, want only [%s]", securityDefiners, expectedSecurityDefiner)
	}
}

func containsString(values []string, needle string) bool {
	for _, value := range values {
		if value == needle {
			return true
		}
	}
	return false
}
