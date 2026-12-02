/**
 * Ownership/fencing contracts-only module boundary. Phase 0 intentionally contains no
 * activation, drain, freeze, or close implementation; those behaviors are composed later
 * through backend-neutral ports from core.
 */
export const OWNERSHIP_MODULE = "ownership" as const;
