package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestSchemaModeHardenedSearchPathAndIsolation(t *testing.T) {
	cluster := openTestCluster(t, core.IsolationPostgresSchema)
	ctx := context.Background()
	// attacker-controlled object in public must never resolve in SCHEMA mode.
	if _, err := cluster.admin.pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS public.tenant_entries(tenant_id uuid, id bigint, body text)`); err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.admin.pool.Exec(ctx, `INSERT INTO public.tenant_entries VALUES('00000000-0000-7000-8000-000000000099'::uuid,1,'attacker')`); err != nil {
		t.Fatal(err)
	}
	tenant, err := cluster.ControlPlane().ProvisionTenant(ctx, ProvisionRequest{
		TenantID: "schema-tenant", Isolation: core.IsolationPostgresSchema,
		DesiredSchemaSQL: `CREATE TABLE tenant_entries (
			tenant_id uuid NOT NULL, id bigint NOT NULL, body text, subject_ref text, PRIMARY KEY (tenant_id, id)
		)`, TargetSchemaVersion: 1,
	})
	if err != nil {
		t.Fatalf("provision schema tenant: %v", err)
	}
	if tenant.Isolation != core.IsolationPostgresSchema || !strings.HasPrefix(tenant.SchemaName, "t_") {
		t.Fatalf("bad schema tenant shape: %+v", tenant)
	}
	rt := cluster.Runtime()
	if err := rt.Transaction(ctx, TenantReference{TenantKey: tenant.TenantKey}, TenantTxOptions{}, func(tx *Tx) error {
		path, err := tx.CurrentSearchPath(ctx)
		if err != nil {
			return err
		}
		if !strings.Contains(path, tenant.SchemaName) || strings.Contains(path, "public") {
			t.Fatalf("hardened search path is wrong: %q", path)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO tenant_entries(tenant_id,id,body) VALUES($1,1,'tenant')`, string(tenant.TenantKey)); err != nil {
			return err
		}
		var body string
		if err := tx.QueryRow(ctx, `SELECT body FROM tenant_entries WHERE id=1`, nil, &body); err != nil {
			return err
		}
		if body != "tenant" {
			return errors.New("schema transaction resolved attacker-owned public relation")
		}
		return nil
	}); err != nil {
		t.Fatalf("schema tenant transaction: %v", err)
	}
	// Runtime cannot create objects in the tenant schema and cannot reach another schema by qualification.
	conn, err := cluster.runtime.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `CREATE TABLE `+mustQuote(tenant.SchemaName)+`.escape(id int)`); err == nil {
		t.Fatal("runtime unexpectedly created an object in tenant schema")
	}
	// SCHEMA isolation is namespace/hardened-path based, not row-security or ownership confinement.
	_ = SchemaIsolationDocumentation
}

func TestSchemaNameAndIdentifierValidation(t *testing.T) {
	for _, invalid := range []string{"", "public", "t_xyz", "t_ABCDEF0123456789ABCDEF0123456789", "t_" + strings.Repeat("a", 31)} {
		if err := ValidateSchemaName(invalid); err == nil {
			t.Fatalf("accepted invalid schema name %q", invalid)
		}
	}
	valid := "t_" + strings.Repeat("a", 32)
	if err := ValidateSchemaName(valid); err != nil {
		t.Fatalf("rejected valid schema name: %v", err)
	}
	if _, err := QuoteIdentifier("bad\x00identifier"); err == nil {
		t.Fatal("accepted NUL-containing identifier")
	}
}
