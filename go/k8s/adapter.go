// Package k8s is the optional Kubernetes deployment/evidence adapter. It does
// not make Kubernetes a correctness dependency and never assumes transparent
// failover, stable storage, or RWOP enforcement without explicit evidence.
package k8s

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"
)

type WorkloadKind string

const (
	WorkloadStatefulSet WorkloadKind = "StatefulSet"
	WorkloadDeployment  WorkloadKind = "Deployment"
	WorkloadDaemonSet   WorkloadKind = "DaemonSet"
	WorkloadPod         WorkloadKind = "Pod"
)

type AccessMode string

const (
	AccessRWOP AccessMode = "ReadWriteOncePod"
	AccessRWO  AccessMode = "ReadWriteOnce"
	AccessROX  AccessMode = "ReadOnlyMany"
	AccessRWX  AccessMode = "ReadWriteMany"
)

type PodIdentityEvidence struct {
	Kind                           WorkloadKind
	Namespace, Name, UID, NodeName string
	Ordinal                        *int
	StatefulSetName                string
}

type StorageAffinityEvidence struct {
	PersistentVolumeClaim string
	VolumeName            string
	AccessModes           []AccessMode
	StorageClass          string
	VolumeNodeAffinity    string
	NodeName              string
	LocalPath             bool
	Ephemeral             bool
}

type TerminationEvidence struct {
	PreStopDrainHook              bool
	TerminationGracePeriodSeconds int64
	ReadinessGateRemoved          bool
	DrainTimeout                  time.Duration
}

type RWOPAttachmentEvidence struct {
	VolumeName       string
	ExclusiveNode    string
	AttachmentID     string
	ControllerFenced bool
	ObservedAt       time.Time
}

type EvidenceSource interface {
	PodIdentity(ctx context.Context, namespace, podName string) (*PodIdentityEvidence, error)
	StorageAffinity(ctx context.Context, namespace, podName string) (*StorageAffinityEvidence, error)
	Termination(ctx context.Context, namespace, podName string) (*TerminationEvidence, error)
	RWOPAttachment(ctx context.Context, namespace, podName, volume string) (*RWOPAttachmentEvidence, error)
}

type Adapter struct{ Source EvidenceSource }

func New(source EvidenceSource) (*Adapter, error) {
	if source == nil {
		return nil, fmt.Errorf("kubernetes evidence source is required")
	}
	return &Adapter{Source: source}, nil
}

var ordinalName = regexp.MustCompile(`^(.+)-([0-9]+)$`)

func ValidateStablePodIdentity(ev PodIdentityEvidence) error {
	if ev.Kind != WorkloadStatefulSet {
		return fmt.Errorf("kubernetes identity must come from a StatefulSet, not %s", ev.Kind)
	}
	if ev.Namespace == "" || ev.Name == "" || ev.UID == "" || ev.NodeName == "" {
		return fmt.Errorf("pod identity evidence is incomplete")
	}
	match := ordinalName.FindStringSubmatch(ev.Name)
	if match == nil || match[1] != ev.StatefulSetName {
		return fmt.Errorf("pod name is not stable StatefulSet ordinal identity")
	}
	if ev.Ordinal == nil || *ev.Ordinal < 0 {
		return fmt.Errorf("StatefulSet ordinal evidence is absent/invalid")
	}
	return nil
}
func (a *Adapter) StablePodIdentity(ctx context.Context, namespace, pod string) (*PodIdentityEvidence, error) {
	ev, err := a.Source.PodIdentity(ctx, namespace, pod)
	if err != nil {
		return nil, err
	}
	if err := ValidateStablePodIdentity(*ev); err != nil {
		return nil, err
	}
	return ev, nil
}

func ValidateStorageAffinity(ev StorageAffinityEvidence) error {
	if ev.Ephemeral {
		return fmt.Errorf("ephemeral storage cannot be authoritative tenant storage")
	}
	if ev.PersistentVolumeClaim == "" || ev.VolumeName == "" {
		return fmt.Errorf("persistent volume claim/volume evidence is required")
	}
	if len(ev.AccessModes) == 0 {
		return fmt.Errorf("volume access-mode evidence is required")
	}
	if ev.VolumeNodeAffinity == "" && ev.NodeName == "" {
		return fmt.Errorf("storage affinity requires volume node affinity or observed attached node evidence")
	}
	if ev.LocalPath && ev.VolumeNodeAffinity == "" {
		return fmt.Errorf("local-path storage requires explicit persistent-volume node affinity evidence")
	}
	return nil
}
func (a *Adapter) StorageAffinity(ctx context.Context, namespace, pod string) (*StorageAffinityEvidence, error) {
	ev, err := a.Source.StorageAffinity(ctx, namespace, pod)
	if err != nil {
		return nil, err
	}
	if err := ValidateStorageAffinity(*ev); err != nil {
		return nil, err
	}
	return ev, nil
}

func ValidateTermination(ev TerminationEvidence) error {
	if !ev.PreStopDrainHook {
		return fmt.Errorf("termination requires a pre-stop drain/ownership-relinquish hook")
	}
	if ev.TerminationGracePeriodSeconds <= 0 {
		return fmt.Errorf("termination grace period evidence is required")
	}
	if !ev.ReadinessGateRemoved {
		return fmt.Errorf("termination evidence does not prove endpoint/readiness removal before stop")
	}
	if ev.DrainTimeout <= 0 || ev.DrainTimeout > time.Duration(ev.TerminationGracePeriodSeconds)*time.Second {
		return fmt.Errorf("drain timeout must fit inside termination grace period")
	}
	return nil
}
func (a *Adapter) TerminationContract(ctx context.Context, namespace, pod string) (*TerminationEvidence, error) {
	ev, err := a.Source.Termination(ctx, namespace, pod)
	if err != nil {
		return nil, err
	}
	if err := ValidateTermination(*ev); err != nil {
		return nil, err
	}
	return ev, nil
}

func ValidateRWOP(storage StorageAffinityEvidence, attachment RWOPAttachmentEvidence) error {
	configured := false
	for _, mode := range storage.AccessModes {
		if mode == AccessRWOP {
			configured = true
		}
	}
	if !configured {
		return fmt.Errorf("RWOP verification requested but volume is not configured ReadWriteOncePod")
	}
	if attachment.VolumeName == "" || attachment.VolumeName != storage.VolumeName {
		return fmt.Errorf("RWOP attachment volume evidence does not match pod volume")
	}
	if attachment.ExclusiveNode == "" || storage.NodeName == "" || attachment.ExclusiveNode != storage.NodeName {
		return fmt.Errorf("RWOP attachment does not prove exclusive attachment on the pod node")
	}
	if attachment.AttachmentID == "" && !attachment.ControllerFenced {
		return fmt.Errorf("RWOP evidence lacks attachment identity/controller fencing proof")
	}
	return nil
}
func (a *Adapter) VerifyRWOP(ctx context.Context, namespace, pod string) error {
	storage, err := a.StorageAffinity(ctx, namespace, pod)
	if err != nil {
		return err
	}
	attachment, err := a.Source.RWOPAttachment(ctx, namespace, pod, storage.VolumeName)
	if err != nil {
		return err
	}
	return ValidateRWOP(*storage, *attachment)
}

// HonestLocalPathWarning is intentionally surfaced in adapter evidence/docs:
// local-path volumes are machine-local failure domains. Kubernetes rescheduling
// alone is not failover and cannot make data available after node loss.
func HonestLocalPathWarning(ev StorageAffinityEvidence) string {
	if !ev.LocalPath {
		return ""
	}
	return "local-path storage is machine-local; node loss requires attested restore-failover/RPO policy, never transparent Kubernetes failover"
}

func hasAccessMode(ev StorageAffinityEvidence, mode AccessMode) bool {
	for _, candidate := range ev.AccessModes {
		if candidate == mode {
			return true
		}
	}
	return false
}
func UsesSharedWritableStorage(ev StorageAffinityEvidence) bool { return hasAccessMode(ev, AccessRWX) }
func VolumeDescription(ev StorageAffinityEvidence) string {
	return strings.TrimSpace(ev.StorageClass + ":" + ev.VolumeName)
}
