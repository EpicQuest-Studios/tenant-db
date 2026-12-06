package ownership

import (
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func attestationFixture(kind core.AttestationKind) core.AttestationEvidence {
	proof := "proof"
	expiry := time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond)
	return core.AttestationEvidence{Kind: kind, AuthorityRef: "orchestrator", ProofRef: &proof, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), ExpiresAt: &expiry}
}

func TestFailoverPolicyRejectsHeartbeatReversibleAndRPOExcess(t *testing.T) {
	policy := FailoverPolicy{Mode: FailoverModeAutomaticWithRPOAck, MaxRPO: time.Minute}
	if _, err := policy.Authorize(attestationFixture(core.AttestationHeartbeatTimeoutSuspect), 0, true, time.Now().UTC()); !core.IsCode(err, core.ErrorCodeMovementBlocked) {
		t.Fatalf("heartbeat error=%v", err)
	}
	evidence := attestationFixture(core.AttestationOrchestratorDeleted)
	evidence.Reversible = true
	if _, err := policy.Authorize(evidence, 0, true, time.Now().UTC()); !core.IsCode(err, core.ErrorCodeMovementBlocked) {
		t.Fatalf("reversible error=%v", err)
	}
	evidence = attestationFixture(core.AttestationOrchestratorDeleted)
	if _, err := policy.Authorize(evidence, 2*time.Minute, true, time.Now().UTC()); !core.IsCode(err, core.ErrorCodeMovementBlocked) {
		t.Fatalf("rpo error=%v", err)
	}
}

func TestFailoverPolicyOperatorAndAcceptedAutomaticDecision(t *testing.T) {
	evidence := attestationFixture(core.AttestationOrchestratorDeleted)
	if _, err := (FailoverPolicy{Mode: FailoverModeOperatorRequired}).Authorize(evidence, 0, false, time.Now().UTC()); !core.IsCode(err, core.ErrorCodeMovementBlocked) {
		t.Fatalf("missing operator error=%v", err)
	}
	decision, err := (FailoverPolicy{Mode: FailoverModeAutomaticWithRPOAck, MaxRPO: time.Minute, RequireProofRef: true}).Authorize(evidence, time.Minute, false, time.Now().UTC())
	if err != nil || decision == nil || !decision.Allowed || !decision.RPOAcknowledged {
		t.Fatalf("automatic decision=%+v err=%v", decision, err)
	}
}
