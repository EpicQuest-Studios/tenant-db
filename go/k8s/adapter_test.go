package k8s

import (
	"context"
	"testing"
	"time"
)

type fakeSource struct {
	pod         PodIdentityEvidence
	storage     StorageAffinityEvidence
	termination TerminationEvidence
	rwop        RWOPAttachmentEvidence
}

func (f fakeSource) PodIdentity(context.Context, string, string) (*PodIdentityEvidence, error) {
	return &f.pod, nil
}
func (f fakeSource) StorageAffinity(context.Context, string, string) (*StorageAffinityEvidence, error) {
	return &f.storage, nil
}
func (f fakeSource) Termination(context.Context, string, string) (*TerminationEvidence, error) {
	return &f.termination, nil
}
func (f fakeSource) RWOPAttachment(context.Context, string, string, string) (*RWOPAttachmentEvidence, error) {
	return &f.rwop, nil
}

func ordinal(v int) *int { return &v }
func validFake() fakeSource {
	return fakeSource{
		pod:         PodIdentityEvidence{Kind: WorkloadStatefulSet, Namespace: "db", Name: "tenantdb-0", UID: "uid", NodeName: "node-a", Ordinal: ordinal(0), StatefulSetName: "tenantdb"},
		storage:     StorageAffinityEvidence{PersistentVolumeClaim: "data-tenantdb-0", VolumeName: "pv-0", AccessModes: []AccessMode{AccessRWOP}, NodeName: "node-a", VolumeNodeAffinity: "node-a", LocalPath: true},
		termination: TerminationEvidence{PreStopDrainHook: true, TerminationGracePeriodSeconds: 30, ReadinessGateRemoved: true, DrainTimeout: 10 * time.Second},
		rwop:        RWOPAttachmentEvidence{VolumeName: "pv-0", ExclusiveNode: "node-a", AttachmentID: "attach-1", ControllerFenced: true, ObservedAt: time.Now().UTC()},
	}
}

func TestKubernetesContractsAcceptExplicitEvidence(t *testing.T) {
	adapter, err := New(validFake())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := adapter.StablePodIdentity(context.Background(), "db", "tenantdb-0"); err != nil {
		t.Fatalf("identity: %v", err)
	}
	if _, err := adapter.StorageAffinity(context.Background(), "db", "tenantdb-0"); err != nil {
		t.Fatalf("storage: %v", err)
	}
	if _, err := adapter.TerminationContract(context.Background(), "db", "tenantdb-0"); err != nil {
		t.Fatalf("termination: %v", err)
	}
	if err := adapter.VerifyRWOP(context.Background(), "db", "tenantdb-0"); err != nil {
		t.Fatalf("rwop: %v", err)
	}
	if HonestLocalPathWarning(validFake().storage) == "" {
		t.Fatal("local-path honesty warning missing")
	}
}

func TestKubernetesContractsRejectAssumptions(t *testing.T) {
	f := validFake()
	f.pod.Kind = WorkloadDeployment
	if err := ValidateStablePodIdentity(f.pod); err == nil {
		t.Fatal("deployment identity accepted")
	}
	f = validFake()
	f.storage.VolumeNodeAffinity = ""
	if err := ValidateStorageAffinity(f.storage); err == nil {
		t.Fatal("local-path without node affinity accepted")
	}
	f = validFake()
	f.termination.PreStopDrainHook = false
	if err := ValidateTermination(f.termination); err == nil {
		t.Fatal("termination without drain hook accepted")
	}
	f = validFake()
	f.rwop.ExclusiveNode = "node-b"
	if err := ValidateRWOP(f.storage, f.rwop); err == nil {
		t.Fatal("non-exclusive rwop attachment accepted")
	}
}
