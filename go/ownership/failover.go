package ownership

import (
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// FailoverMode is the explicit operator policy for restore-based failover.
// The safe default is manual denial; heartbeat loss never authorizes failover.
type FailoverMode string

const (
	FailoverModeManualDeny          FailoverMode = "manual-deny"
	FailoverModeOperatorRequired    FailoverMode = "operator-required"
	FailoverModeAutomaticWithRPOAck FailoverMode = "automatic-with-rpo-ack"
)

type FailoverPolicy struct {
	Mode                  FailoverMode
	AcceptedAuthorities   []string
	AcceptedEvidenceKinds []core.AttestationKind
	MaxRPO                time.Duration
	RequireProofRef       bool
}

type FailoverDecision struct {
	Allowed         bool            `json:"allowed"`
	Reason          string          `json:"reason"`
	Evidence        core.JSONObject `json:"evidence,omitempty"`
	RPOAcknowledged bool            `json:"rpoAcknowledged"`
}

func policyContainsString(values []string, wanted string) bool {
	if len(values) == 0 {
		return true
	}
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}
func policyContainsKind(values []core.AttestationKind, wanted core.AttestationKind) bool {
	if len(values) == 0 {
		return wanted == core.AttestationOperatorApproved || wanted == core.AttestationOrchestratorDeleted || wanted == core.AttestationStorageDetached || wanted == core.AttestationInstanceTerminated
	}
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

// ValidateAttestation implements the spec's high-assurance death-evidence
// boundary. Reversible, expired, unauthoritative, or heartbeat-suspect evidence
// is never death proof.
func ValidateAttestation(evidence core.AttestationEvidence, now time.Time, policy FailoverPolicy) error {
	op := "ownership.failover.attestation"
	if err := evidence.Validate(); err != nil {
		return err
	}
	if err := evidence.Kind.Validate(); err != nil {
		return err
	}
	if evidence.Kind == core.AttestationHeartbeatTimeoutSuspect {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "heartbeat-timeout-suspect never proves source death", false)
	}
	if evidence.Reversible {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "reversible evidence cannot authorize restore failover", false)
	}
	if evidence.ExpiresAt != nil && !now.UTC().Before(evidence.ExpiresAt.UTC()) {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "attestation evidence is expired", false)
	}
	if !policyContainsKind(policy.AcceptedEvidenceKinds, evidence.Kind) || !policyContainsString(policy.AcceptedAuthorities, evidence.AuthorityRef) {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "attestation kind/authority is not accepted by failover policy", false)
	}
	if policy.RequireProofRef && evidence.ProofRef == nil {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "failover policy requires attestation proof reference", false)
	}
	return nil
}

// Authorize evaluates attestation plus explicit RPO acknowledgment. Automatic
// failover is therefore an audited deployment choice rather than a hidden safe
// default.
func (p FailoverPolicy) Authorize(evidence core.AttestationEvidence, rpo time.Duration, operatorApproved bool, now time.Time) (*FailoverDecision, error) {
	op := "ownership.failover.authorize"
	if p.Mode == "" {
		p.Mode = FailoverModeManualDeny
	}
	if p.Mode == FailoverModeManualDeny {
		return &FailoverDecision{Allowed: false, Reason: "manual-deny"}, core.NewError(core.ErrorCodeMovementBlocked, op, "restore failover is disabled by operator policy", false)
	}
	if p.Mode == FailoverModeOperatorRequired && !operatorApproved {
		return &FailoverDecision{Allowed: false, Reason: "operator-approval-required"}, core.NewError(core.ErrorCodeMovementBlocked, op, "operator approval is required for restore failover", false)
	}
	if err := ValidateAttestation(evidence, now, p); err != nil {
		return &FailoverDecision{Allowed: false, Reason: "attestation-rejected"}, err
	}
	if p.Mode == FailoverModeAutomaticWithRPOAck {
		if p.MaxRPO < 0 {
			return &FailoverDecision{Allowed: false, Reason: "invalid-rpo-policy"}, core.NewError(core.ErrorCodeMovementBlocked, op, "maximum RPO must not be negative", false)
		}
		if rpo < 0 || rpo > p.MaxRPO {
			return &FailoverDecision{Allowed: false, Reason: "rpo-exceeds-policy"}, core.NewError(core.ErrorCodeMovementBlocked, op, "restore point exceeds acknowledged RPO policy", false)
		}
	}
	return &FailoverDecision{Allowed: true, Reason: "accepted", RPOAcknowledged: p.Mode == FailoverModeAutomaticWithRPOAck, Evidence: core.JSONObject{"attestationKind": string(evidence.Kind), "authorityRef": evidence.AuthorityRef, "rpoMilliseconds": rpo.Milliseconds()}}, nil
}
