/**
 * PostgreSQL backend adapter surface. Phase 0 intentionally contains no engine implementation;
 * Phase 3 adds the PostgreSQL runtime behind this stable subpath.
 */
export const POSTGRES_BACKEND = "postgres" as const;
