package litestream

import (
	"context"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestLitestreamOwnedObjectsAndFailClosedGuardrails(t *testing.T) {
	adapter, err := New(Config{DatabaseRoot: t.TempDir(), HostId: "host-a"})
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := adapter.OwnedObjects(context.Background(), "v")
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Objects) != 2 || inventory.Objects[0]["name"] != "_litestream_seq" || inventory.Objects[1]["name"] != "_litestream_lock" {
		t.Fatalf("owned objects: %+v", inventory.Objects)
	}
	fence := core.WriteFence{FenceId: core.FenceId(core.MustNewUUIDv7())}
	if barrier, err := adapter.WaitForReplicaBarrier(context.Background(), "dbt-0123456789abcdef0123456789abcdef", fence); !core.IsCode(err, core.ErrorCodeReplicationUnavailable) || barrier != nil {
		t.Fatalf("uncertified barrier=%+v err=%v", barrier, err)
	}
	if _, err := adapter.DetachReplica(context.Background(), "dbt-0123456789abcdef0123456789abcdef", &fence); !core.IsCode(err, core.ErrorCodeReplicationUnavailable) {
		t.Fatalf("uncertified detach error=%v", err)
	}
	if adapter.GuardrailEvidence()["certificationStatus"] != "uncertified-out-of-band-dr-only" {
		t.Fatalf("guardrail evidence: %v", adapter.GuardrailEvidence())
	}
}

func TestLitestreamOutOfBandStorageAttachmentValidation(t *testing.T) {
	root := t.TempDir()
	adapter, err := New(Config{DatabaseRoot: root, HostId: "host-a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := adapter.ValidateOutOfBandDRStorage(core.SafePath{RootedPath: root + "/tenant.db"}); err != nil {
		t.Fatalf("same attachment rejected: %v", err)
	}
	if err := adapter.ValidateOutOfBandDRStorage(core.SafePath{RootedPath: "/tmp/outside"}); err == nil {
		t.Fatal("outside storage attachment accepted")
	}
}
