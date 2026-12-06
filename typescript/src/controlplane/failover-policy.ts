import type { JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { AttestationEvidence, InstanceRecord } from "../core/records.js";

export type FailoverMode = "manual-operator-approval" | "automatic-with-rpo-ack";

export interface RpoEvidence {
  readonly artifactId: string;
  readonly artifactCreatedAt: string;
  readonly artifactCoverage: string;
  readonly artifactSha256?: string;
  readonly sourcePosition?: JsonObject;
  /** Opaque application/deployment measurement of accepted data loss or freshness proof. */
  readonly acceptedRpo: JsonObject;
  readonly acknowledgedBy: string;
  readonly acknowledgedAt: string;
  readonly acknowledgedRpoLoss: boolean;
}

export interface OperatorFailoverPolicyOptions {
  readonly acceptedAttestationKinds?: readonly AttestationEvidence["kind"][];
  readonly maximumAttestationAgeMs?: number;
  readonly requireProofRef?: boolean;
  readonly allowAutomaticWithRpoAck?: boolean;
  readonly now?: () => number;
}

export interface FailoverPolicyDecision {
  readonly permitted: boolean;
  readonly mode: FailoverMode;
  readonly findings: readonly string[];
  readonly attestationKind?: AttestationEvidence["kind"];
  readonly rpoArtifactId?: string;
}

export interface RestoreFailoverPolicyInput {
  readonly mode: FailoverMode;
  readonly attestation: AttestationEvidence;
  readonly targetInstance: InstanceRecord;
  readonly rpoEvidence: RpoEvidence;
  readonly operatorApprovalRef?: string;
}

function blocked(op: string, message: string): TenantDbError {
  return new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message });
}

function validTimestamp(value: string): boolean {
  const time = Date.parse(value);
  return Number.isFinite(time);
}

/** Explicit operator policy gate for restore failover and decommissioning. There is no safe automatic default. */
export class OperatorFailoverPolicy {
  private readonly acceptedKinds: ReadonlySet<AttestationEvidence["kind"]>;
  private readonly maximumAgeMs: number;
  private readonly requireProofRef: boolean;
  private readonly allowAutomatic: boolean;
  private readonly now: () => number;

  constructor(options: OperatorFailoverPolicyOptions = {}) {
    this.acceptedKinds = new Set(options.acceptedAttestationKinds ?? ["operator-approved", "orchestrator-deleted", "storage-detached", "instance-terminated"]);
    this.maximumAgeMs = options.maximumAttestationAgeMs ?? 15 * 60 * 1000;
    this.requireProofRef = options.requireProofRef ?? true;
    this.allowAutomatic = options.allowAutomaticWithRpoAck ?? false;
    this.now = options.now ?? Date.now;
  }

  evaluateRestoreFailover(input: RestoreFailoverPolicyInput): FailoverPolicyDecision {
    const findings: string[] = [];
    const attestation = input.attestation;
    if (attestation.kind === "heartbeat-timeout-suspect") findings.push("heartbeat-timeout-suspect never proves source death");
    if (!this.acceptedKinds.has(attestation.kind)) findings.push(`attestation kind ${attestation.kind} is not accepted by policy`);
    if (attestation.authorityRef.length === 0) findings.push("attestation authorityRef is required");
    if (this.requireProofRef && (attestation.proofRef === undefined || attestation.proofRef.length === 0)) findings.push("high-assurance attestation proofRef is required");
    if (!validTimestamp(attestation.createdAt)) findings.push("attestation createdAt is invalid");
    else if (Date.parse(attestation.createdAt) > this.now() + 30_000) findings.push("attestation createdAt is in the future beyond clock-skew tolerance");
    else if (this.now() - Date.parse(attestation.createdAt) > this.maximumAgeMs) findings.push("attestation is older than the policy maximum");
    if (attestation.expiresAt !== undefined && (!validTimestamp(attestation.expiresAt) || Date.parse(attestation.expiresAt) <= this.now())) findings.push("attestation is expired");
    if (input.targetInstance.state !== "active" && input.targetInstance.state !== "joining") findings.push("target instance is not active/joining and eligible");
    if (input.targetInstance.state === "decommissioned" || input.targetInstance.state === "draining") findings.push("target instance is draining/decommissioned");
    if (input.rpoEvidence.artifactId.length === 0) findings.push("RPO evidence lacks artifactId");
    if (!validTimestamp(input.rpoEvidence.artifactCreatedAt)) findings.push("RPO artifact timestamp is invalid");
    if (!["consistent-snapshot", "archive-point", "complete-post-freeze"].includes(input.rpoEvidence.artifactCoverage)) findings.push("RPO artifact coverage is not a restorable consistency point");
    if (Object.keys(input.rpoEvidence.acceptedRpo).length === 0) findings.push("accepted RPO measurement must be explicit and non-empty");
    if (!input.rpoEvidence.acknowledgedRpoLoss) findings.push("accepted RPO loss/freshness posture was not explicitly acknowledged");
    if (input.rpoEvidence.acknowledgedBy.length === 0 || !validTimestamp(input.rpoEvidence.acknowledgedAt)) findings.push("RPO acknowledgement authority/time is invalid");
    if (input.mode === "manual-operator-approval" && (input.operatorApprovalRef === undefined || input.operatorApprovalRef.length === 0)) {
      findings.push("manual restore failover requires operatorApprovalRef");
    }
    if (input.mode === "automatic-with-rpo-ack" && !this.allowAutomatic) {
      findings.push("automatic-with-rpo-ack is disabled by policy");
    }
    return {
      permitted: findings.length === 0,
      mode: input.mode,
      findings,
      attestationKind: attestation.kind,
      rpoArtifactId: input.rpoEvidence.artifactId,
    };
  }

  assertRestoreFailoverPermitted(input: RestoreFailoverPolicyInput, op = "OperatorFailoverPolicy.restoreFailover"): FailoverPolicyDecision {
    const decision = this.evaluateRestoreFailover(input);
    if (!decision.permitted) throw blocked(op, `restore failover is not permitted: ${decision.findings.join("; ")}`);
    return decision;
  }

  assertDecommissionPermitted(instance: InstanceRecord, evidence: AttestationEvidence, op = "OperatorFailoverPolicy.decommission"): void {
    if (evidence.kind === "heartbeat-timeout-suspect" || !this.acceptedKinds.has(evidence.kind)) {
      throw blocked(op, "decommission attestation is not accepted high-assurance evidence");
    }
    if (evidence.authorityRef.length === 0 || (this.requireProofRef && evidence.proofRef === undefined)) {
      throw blocked(op, "decommission attestation lacks authority/proof");
    }
    if (evidence.expiresAt !== undefined && Date.parse(evidence.expiresAt) <= this.now()) {
      throw blocked(op, "decommission attestation is expired");
    }
    if (instance.state !== "draining" && instance.state !== "offline" && instance.state !== "decommissioned") {
      throw blocked(op, "instance must be drained or offline before decommissioning");
    }
  }
}
