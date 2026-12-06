import { TenantDbError } from "../core/errors.js";
import type { ArtifactCoverage, ArtifactPurpose, MovementKind, MovementRecord, MovementState } from "../core/records.js";

export const COPY_MOVEMENT_PATH = ["planned", "initiated", "prefetching", "quiescing", "final-copying", "verifying", "switching", "completed"] as const satisfies readonly MovementState[];
export const HANDOFF_MOVEMENT_PATH = ["planned", "initiated", "quiescing", "handoff-closing", "verifying", "switching", "completed"] as const satisfies readonly MovementState[];
export const NONTERMINAL_MOVEMENT_STATES = new Set<MovementState>(["planned", "initiated", "prefetching", "quiescing", "final-copying", "handoff-closing", "verifying", "switching", "aborting"]);
export const TERMINAL_MOVEMENT_STATES = new Set<MovementState>(["completed", "aborted", "blocked", "failed"]);

export function movementPathForKind(kind: MovementKind): readonly MovementState[] {
  return kind === "same-storage-handoff" ? HANDOFF_MOVEMENT_PATH : COPY_MOVEMENT_PATH;
}

export function expectedMovementSuccessor(kind: MovementKind, state: MovementState): MovementState | undefined {
  const path = movementPathForKind(kind);
  const index = path.indexOf(state);
  return index >= 0 && index + 1 < path.length ? path[index + 1] : undefined;
}

export function isNonterminalMovementState(state: MovementState): boolean { return NONTERMINAL_MOVEMENT_STATES.has(state); }
export function isTerminalMovementState(state: MovementState): boolean { return TERMINAL_MOVEMENT_STATES.has(state); }

export function movementTransitionError(op: string, message: string): TenantDbError {
  return new TenantDbError("MOVEMENT_BLOCKED", { op, backend: "registry", retryable: false, message });
}

export function assertMovementTransition(movement: MovementRecord, nextState: MovementState, op: string): void {
  if (nextState === "aborting" && isNonterminalMovementState(movement.state)) return;
  if (nextState === "aborted" && movement.state === "aborting") return;
  if ((nextState === "blocked" || nextState === "failed") && isNonterminalMovementState(movement.state)) return;
  const expected = expectedMovementSuccessor(movement.kind, movement.state);
  if (expected !== nextState) {
    throw movementTransitionError(op, `movement ${movement.movementId} cannot transition ${movement.state} -> ${nextState}; expected ${String(expected)}`);
  }
}

export function assertFinalArtifactActivationEvidence(input: {
  readonly purpose: ArtifactPurpose;
  readonly coverage: ArtifactCoverage;
  readonly movementId: string;
  readonly expectedMovementId: string;
  readonly writeFenceId?: string;
  readonly expectedWriteFenceId?: string;
}, op: string): void {
  if (input.purpose !== "movement-final" || input.coverage !== "complete-post-freeze") {
    throw new TenantDbError("TRANSFER_FAILED", { op, backend: "transport", retryable: false, message: "only a complete post-freeze final movement artifact may activate a target" });
  }
  if (input.movementId !== input.expectedMovementId) {
    throw new TenantDbError("TRANSFER_FAILED", { op, backend: "transport", retryable: false, message: "final artifact is not bound to this movement" });
  }
  if (input.expectedWriteFenceId !== undefined && input.writeFenceId !== input.expectedWriteFenceId) {
    throw new TenantDbError("TRANSFER_FAILED", { op, backend: "transport", retryable: false, message: "final artifact is not bound to the durable write fence" });
  }
}

export function assertPrefetchArtifactNonAuthoritative(input: { readonly purpose: ArtifactPurpose; readonly coverage: ArtifactCoverage }, op: string): void {
  if (input.purpose !== "movement-prefetch" || input.coverage !== "prefetch-nonauthoritative") {
    throw new TenantDbError("TRANSFER_FAILED", { op, backend: "transport", retryable: false, message: "prefetch evidence must be explicitly non-authoritative" });
  }
}

export type MovementRecoveryAction =
  | "no-action"
  | "resume-or-validated-abort"
  | "validate-or-discard-prefetch"
  | "resume-final-copy-or-validated-abort"
  | "resolve-ambiguous-commit"
  | "activate-target-after-committed-switch"
  | "operator-intervention-required";

/** Spec §10.4 restart-window classifier. It never guesses committed state. */
export function classifyMovementRecovery(movement: MovementRecord): MovementRecoveryAction {
  switch (movement.state) {
    case "completed": return movement.evidence?.targetActivationComplete === true ? "no-action" : "activate-target-after-committed-switch";
    case "aborted": case "blocked": case "failed": return "no-action";
    case "prefetching": return "validate-or-discard-prefetch";
    case "quiescing": case "final-copying": return "resume-final-copy-or-validated-abort";
    case "handoff-closing": return "resume-or-validated-abort";
    case "verifying": case "switching": return movement.finalArtifactId !== undefined || movement.kind === "same-storage-handoff" ? "resolve-ambiguous-commit" : "operator-intervention-required";
    case "planned": case "initiated": return "resume-or-validated-abort";
    case "aborting": return "resolve-ambiguous-commit";
  }
}

/** Abort is safe only after registry state itself proves the commit never landed. */
export function hasNoCommitProof(input: {
  readonly movementState: MovementState;
  readonly placementOwnerInstanceId: string;
  readonly sourceInstanceId: string;
  readonly placementOwnerEpoch: bigint;
  readonly sourceOwnerEpoch: bigint;
  readonly activeMovementId?: string;
  readonly movementId: string;
}): boolean {
  return input.movementState !== "completed"
    && input.placementOwnerInstanceId === input.sourceInstanceId
    && input.placementOwnerEpoch === input.sourceOwnerEpoch
    && input.activeMovementId === input.movementId;
}
