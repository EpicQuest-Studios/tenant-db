/**
 * schema-reconciler integration contracts-only module boundary. Phase 0 intentionally
 * contains no scheduler and never imports concrete sqlite or postgres engine packages.
 */
export const RECONCILER_MODULE = "reconciler" as const;
