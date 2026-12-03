package postgres

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestStrictAdmissionRLSIsolationAndRollback(t *testing.T) {
	cluster := openTestCluster(t, core.IsolationPostgresQuery)
	reconcileSharedQuerySchema(t, cluster)
	inventory := queryTestInventory()
	rls, err := cluster.ControlPlane().VerifyRLS(context.Background(), inventory)
	if err != nil || !rls.OK() {
		t.Fatalf("RLS verification failed: %v %+v", err, rls)
	}
	alpha := provisionQueryTenant(t, cluster, "tenant-alpha_1")
	beta := provisionQueryTenant(t, cluster, "tenant-beta-2")
	if alpha.TenantKey == beta.TenantKey {
		t.Fatal("tenant keys are not distinct")
	}
	if err := alpha.TenantKey.Validate(); err != nil {
		t.Fatalf("non-UUID external tenant did not map to UUID key: %v", err)
	}
	ctx := context.Background()
	rt := cluster.Runtime()
	// READ WRITE strict admission and tenant-local RLS INSERT.
	if err := rt.Transaction(ctx, TenantReference{TenantID: "tenant-alpha_1"}, TenantTxOptions{}, func(tx *Tx) error {
		tag, err := tx.Exec(ctx, "INSERT INTO tenant_entries(tenant_id,id,body,subject_ref) VALUES($1,$2,$3,$4)", string(alpha.TenantKey), int64(1), "alpha row", "subject-a")
		if err != nil {
			return err
		}
		if tag.RowsAffected != 1 {
			t.Fatalf("insert rows=%d", tag.RowsAffected)
		}
		ro, err := tx.ValidateReadOnlyTransactionMode(ctx)
		if err != nil || ro {
			t.Fatalf("read-write transaction reported read-only=%v err=%v", ro, err)
		}
		return nil
	}); err != nil {
		t.Fatalf("read-write tenant transaction: %v", err)
	}
	// Explicit READ ONLY strict admission can read and server-enforces writes closed.
	if err := rt.Transaction(ctx, TenantReference{TenantKey: alpha.TenantKey}, TenantTxOptions{ReadOnly: true}, func(tx *Tx) error {
		ro, err := tx.ValidateReadOnlyTransactionMode(ctx)
		if err != nil || !ro {
			t.Fatalf("read-only transaction mode=%v err=%v", ro, err)
		}
		var count int64
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM tenant_entries", nil, &count); err != nil {
			return err
		}
		if count != 1 {
			t.Fatalf("tenant alpha saw %d rows", count)
		}
		_, err = tx.Exec(ctx, "INSERT INTO tenant_entries(tenant_id,id) VALUES($1,99)", string(alpha.TenantKey))
		if err == nil {
			t.Fatal("read-only transaction permitted insert")
		}
		return errors.New("rollback expected write probe")
	}); err == nil || !strings.Contains(err.Error(), "rollback expected") {
		t.Fatalf("read-only probe did not roll back deterministically: %v", err)
	}
	// Cross-tenant isolation and zero rows without context.
	if err := rt.Transaction(ctx, TenantReference{TenantKey: beta.TenantKey}, TenantTxOptions{ReadOnly: true}, func(tx *Tx) error {
		var count int64
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM tenant_entries", nil, &count); err != nil {
			return err
		}
		if count != 0 {
			t.Fatalf("tenant beta inherited %d rows", count)
		}
		_, err := tx.Exec(ctx, "INSERT INTO tenant_entries(tenant_id,id) VALUES($1,1)", string(alpha.TenantKey))
		if err == nil {
			t.Fatal("RLS WITH CHECK permitted cross-tenant insert")
		}
		return errors.New("rollback cross-tenant write probe")
	}); err == nil {
		t.Fatal("cross-tenant write probe unexpectedly committed")
	}
	// Interleaved tenants on one small pool remain isolated.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		key := alpha.TenantKey
		want := int64(1)
		if i%2 == 1 {
			key, want = beta.TenantKey, 0
		}
		wg.Add(1)
		go func(k core.TenantKey, expected int64) {
			defer wg.Done()
			errs <- rt.Transaction(ctx, TenantReference{TenantKey: k}, TenantTxOptions{ReadOnly: true}, func(tx *Tx) error {
				var count int64
				if err := tx.QueryRow(ctx, "SELECT count(*) FROM tenant_entries", nil, &count); err != nil {
					return err
				}
				if count != expected {
					return errors.New("interleaved tenant isolation failure")
				}
				return nil
			})
		}(key, want)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("interleaved tenant transaction: %v", err)
		}
	}
	// Rollback cannot leave context; attempted writes roll back.
	_ = rt.Transaction(ctx, TenantReference{TenantKey: alpha.TenantKey}, TenantTxOptions{}, func(tx *Tx) error {
		_, _ = tx.Exec(ctx, "INSERT INTO tenant_entries(tenant_id,id,body) VALUES($1,2,'rollback')", string(alpha.TenantKey))
		return errors.New("force rollback")
	})
	if err := rt.Transaction(ctx, TenantReference{TenantKey: beta.TenantKey}, TenantTxOptions{ReadOnly: true}, func(tx *Tx) error {
		var count int64
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM tenant_entries", nil, &count); err != nil {
			return err
		}
		if count != 0 {
			return errors.New("rollback tenant context leaked")
		}
		return nil
	}); err != nil {
		t.Fatalf("rollback isolation check: %v", err)
	}
	// Raw direct runtime connection with no transaction-local context sees and inserts nothing.
	conn, err := cluster.runtime.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	var nakedCount int64
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM tenant_entries").Scan(&nakedCount); err != nil {
		t.Fatalf("naked select: %v", err)
	}
	if nakedCount != 0 {
		t.Fatalf("absent tenant context saw %d rows", nakedCount)
	}
	if _, err := conn.Exec(ctx, "INSERT INTO tenant_entries(tenant_id,id) VALUES($1,1)", string(alpha.TenantKey)); err == nil {
		t.Fatal("absent tenant context inserted")
	}
	// Runtime role cannot mutate lifecycle, truncate, execute DDL, or escalate role.
	for _, sql := range []string{
		"UPDATE tenantdb_control.tenant_lifecycle SET state='active'",
		"TRUNCATE tenant_entries",
		"CREATE TABLE runtime_escape(id int)",
		"SET ROLE tenantdb_control",
	} {
		if _, err := conn.Exec(ctx, sql); err == nil {
			t.Fatalf("runtime role unexpectedly executed %q", sql)
		}
	}
	// Nested savepoint inherits admission; error rollback is local.
	if err := rt.Transaction(ctx, TenantReference{TenantKey: alpha.TenantKey}, TenantTxOptions{}, func(tx *Tx) error {
		return tx.Transaction(ctx, func(nested *Tx) error {
			if nested.TenantKey() != alpha.TenantKey {
				return errors.New("nested admission was not inherited")
			}
			_, err := nested.Exec(ctx, "INSERT INTO tenant_entries(tenant_id,id) VALUES($1,3)", string(alpha.TenantKey))
			if err != nil {
				return err
			}
			return errors.New("discard nested write")
		})
	}); err == nil {
		t.Fatal("savepoint error unexpectedly propagated as success")
	}
}

func TestLifecycleAdmissionMatrixAndAdvisoryQuiescence(t *testing.T) {
	cluster := openTestCluster(t, core.IsolationPostgresQuery)
	reconcileSharedQuerySchema(t, cluster)
	tenant := provisionQueryTenant(t, cluster, "quiesce-tenant")
	ctx := context.Background()
	missing := core.TenantKey("0193f7c0-0000-7000-8000-000000000001")
	requireCode(t, cluster.Runtime().Transaction(ctx, TenantReference{TenantKey: missing}, TenantTxOptions{}, func(*Tx) error { return nil }), core.ErrorCodeTenantNotFound)
	// A strict READ WRITE transaction holds the shared xact lock. unlock_all must not release it.
	admitted := make(chan struct{})
	release := make(chan struct{})
	txErr := make(chan error, 1)
	go func() {
		txErr <- cluster.Runtime().Transaction(context.Background(), TenantReference{TenantKey: tenant.TenantKey}, TenantTxOptions{}, func(tx *Tx) error {
			// Advisory-lock manipulation is now forbidden by the strong tenant SQL
			// guard. The rejected statement cannot release the admission lock.
			if _, err := tx.Exec(ctx, "SELECT pg_advisory_unlock_all()"); err == nil {
				t.Error("advisory unlock unexpectedly passed the tenant SQL guard")
			}
			close(admitted)
			<-release
			return nil
		})
	}()
	<-admitted
	pids, err := cluster.ControlPlane().BackendsHoldingLifecycleLock(ctx, tenant.TenantKey)
	if err != nil {
		t.Fatalf("backends holding lock: %v", err)
	}
	if len(pids) == 0 {
		t.Fatal("pg_advisory_unlock_all released the transaction-scoped strict admission lock")
	}
	transitionDone := make(chan error, 1)
	go func() {
		transitionDone <- func() error {
			_, err := cluster.ControlPlane().TransitionTenant(context.Background(), tenant.TenantKey, core.TenantErasing, LifecycleTransitionOptions{DrainDeadline: 100 * time.Millisecond, CancelRunaway: true})
			return err
		}()
	}()
	// Let the exclusive lock attempt start, then close the transaction. It should then drain and commit.
	time.Sleep(30 * time.Millisecond)
	close(release)
	if err := <-transitionDone; err != nil {
		t.Fatalf("quiescing transition failed: %v", err)
	}
	if err := <-txErr; err != nil {
		t.Fatalf("strict transaction: %v", err)
	}
	requireCode(t, cluster.Runtime().Transaction(ctx, TenantReference{TenantKey: tenant.TenantKey}, TenantTxOptions{ReadOnly: true}, func(*Tx) error { return nil }), core.ErrorCodeTenantErasing)
	// Matrix spot checks for exact state errors.
	matrix := []struct {
		state core.TenantLifecycleState
		code  core.ErrorCode
	}{
		{core.TenantSuspended, core.ErrorCodeTenantSuspended}, {core.TenantArchiving, core.ErrorCodeTenantStateConflict}, {core.TenantArchived, core.ErrorCodeTenantArchived},
		{core.TenantRestoring, core.ErrorCodeTenantRestoring}, {core.TenantDeleting, core.ErrorCodeTenantDeleting}, {core.TenantDeleted, core.ErrorCodeTenantDeleted},
		{core.TenantPurging, core.ErrorCodeTenantDeleted}, {core.TenantErased, core.ErrorCodeTenantErased},
	}
	for _, row := range matrix {
		if _, err := cluster.control.pool.Exec(ctx, `UPDATE tenantdb_control.tenant_lifecycle SET state=$2 WHERE tenant_key=$1::uuid`, string(tenant.TenantKey), string(row.state)); err != nil {
			t.Fatal(err)
		}
		requireCode(t, cluster.Runtime().Transaction(ctx, TenantReference{TenantKey: tenant.TenantKey}, TenantTxOptions{}, func(*Tx) error { return nil }), row.code)
	}
}
