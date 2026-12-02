/**
 * SQLite backend adapter surface. Phase 0 intentionally contains no engine implementation;
 * Phase 1 adds the embedded SQLite runtime behind this stable subpath.
 */
export const SQLITE_BACKEND = "sqlite" as const;
