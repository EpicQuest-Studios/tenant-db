import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { canonicalJson, type JsonObject, type JsonValue } from "./canonical-json.js";
import { TenantDbError } from "./errors.js";
import type { AuditEvent } from "./records.js";
import type { LogRecord } from "./ports.js";

export interface PrivacyScanOptions {
  /** Deployment/application-supplied raw values that must never appear in telemetry. */
  readonly sensitiveValues?: readonly string[];
  /** Additional key names treated as confidential. Matching is case-insensitive. */
  readonly sensitiveKeys?: readonly string[];
}

export interface PrivacyScanFinding {
  readonly kind: "sensitive-key" | "sensitive-value" | "email-like" | "secret-like" | "raw-sql-like" | "raw-tenant-id-field";
  readonly path: string;
  readonly rule: string;
}

const DEFAULT_SENSITIVE_KEYS = new Set([
  "tenantid",
  "tenant_id",
  "rawtenantid",
  "raw_tenant_id",
  "datasubject",
  "subject",
  "email",
  "phone",
  "address",
  "payload",
  "rowpayload",
  "row",
  "rows",
  "bindvalue",
  "bindvalues",
  "binds",
  "parameter",
  "parameters",
  "secret",
  "secretkey",
  "datakey",
  "plaintextdatakey",
  "wrappeddatakey",
  "privatekey",
  "keymaterial",
]);

const EMAIL_LIKE = /[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}/gu;
const SECRET_LIKE = /(?:-----BEGIN [A-Z ]*PRIVATE KEY-----|(?:api|secret|token|password|passwd|pwd)[_-]?key\s*[:=]\s*[^\s,;]+)/iu;
const SQL_PAYLOAD_LIKE = /\b(?:INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM|VALUES\s*\()/iu;

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function normalizedSensitiveValues(options: PrivacyScanOptions): readonly string[] {
  return [...new Set((options.sensitiveValues ?? []).filter((value) => value.length > 0))].sort((a, b) => b.length - a.length);
}

function scanText(text: string, path: string, options: PrivacyScanOptions, findings: PrivacyScanFinding[]): void {
  for (const sensitive of normalizedSensitiveValues(options)) {
    if (text.includes(sensitive)) {
      findings.push({ kind: sensitive.length >= 8 && /^[A-Za-z0-9_-]+$/.test(sensitive) ? "sensitive-value" : "sensitive-value", path, rule: "configured-sensitive-value" });
    }
  }
  if (EMAIL_LIKE.test(text)) {
    EMAIL_LIKE.lastIndex = 0;
    findings.push({ kind: "email-like", path, rule: "email-like-token" });
  }
  EMAIL_LIKE.lastIndex = 0;
  if (SECRET_LIKE.test(text)) {
    findings.push({ kind: "secret-like", path, rule: "secret-or-private-key-token" });
  }
  if (SQL_PAYLOAD_LIKE.test(text)) {
    findings.push({ kind: "raw-sql-like", path, rule: "sql-with-possible-row-payload" });
  }
}

export function scanPrivacyValue(value: unknown, options: PrivacyScanOptions = {}, path = "$"): readonly PrivacyScanFinding[] {
  const findings: PrivacyScanFinding[] = [];
  const sensitiveKeys = new Set((options.sensitiveKeys ?? []).map((key) => key.toLowerCase()));
  const visit = (current: unknown, currentPath: string, keyName?: string): void => {
    if (keyName !== undefined) {
      const normalizedKey = keyName.toLowerCase();
      if (DEFAULT_SENSITIVE_KEYS.has(normalizedKey) || sensitiveKeys.has(normalizedKey)) {
        findings.push({
          kind: normalizedKey === "tenantid" || normalizedKey === "tenant_id" || normalizedKey === "rawtenantid" || normalizedKey === "raw_tenant_id" ? "raw-tenant-id-field" : "sensitive-key",
          path: currentPath,
          rule: keyName,
        });
      }
    }
    if (typeof current === "string") {
      scanText(current, currentPath, options, findings);
      return;
    }
    if (Array.isArray(current)) {
      current.forEach((entry, index) => visit(entry, `${currentPath}[${index}]`));
      return;
    }
    if (isPlainObject(current)) {
      for (const [key, entry] of Object.entries(current)) {
        visit(entry, `${currentPath}.${key}`, key);
      }
    }
  };
  visit(value, path);
  return findings;
}

export function redactPrivacyText(text: string, options: PrivacyScanOptions = {}): string {
  let result = text;
  for (const sensitive of normalizedSensitiveValues(options)) {
    result = result.split(sensitive).join("[redacted]");
  }
  result = result.replace(EMAIL_LIKE, "[redacted-email]");
  result = result.replace(/-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----/gu, "[redacted-private-key]");
  return result;
}

export function redactPrivacyValue<T>(value: T, options: PrivacyScanOptions = {}): T {
  if (typeof value === "string") {
    return redactPrivacyText(value, options) as T;
  }
  if (Array.isArray(value)) {
    return value.map((entry) => redactPrivacyValue(entry, options)) as T;
  }
  if (isPlainObject(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => {
      const normalized = key.toLowerCase();
      if (DEFAULT_SENSITIVE_KEYS.has(normalized) || (options.sensitiveKeys ?? []).map((item) => item.toLowerCase()).includes(normalized)) {
        return [key, "[redacted]"];
      }
      return [key, redactPrivacyValue(entry, options)];
    })) as T;
  }
  return value;
}

export function assertPrivacyScanClean(value: unknown, options: PrivacyScanOptions = {}, op = "privacy.scan"): void {
  const findings = scanPrivacyValue(value, options);
  if (findings.length !== 0) {
    throw new TenantDbError("ARTIFACT_ACCESS_DENIED", {
      op,
      retryable: false,
      message: "privacy scan found raw tenant, subject, payload, SQL, or secret material",
      details: { findings: findings.map((finding) => ({ kind: finding.kind, path: finding.path, rule: finding.rule })) as unknown as JsonValue[] },
    });
  }
}

export function assertAuditEventPrivacy(event: AuditEvent, options: PrivacyScanOptions = {}): void {
  const document = event as unknown as Record<string, unknown>;
  const allowed = new Set(["eventId", "eventType", "actorRef", "tenantKey", "operationId", "artifactId", "outcome", "reason", "evidenceHash", "createdAt", "privacyClass"]);
  for (const key of Object.keys(document)) {
    if (!allowed.has(key)) {
      throw new TenantDbError("ARTIFACT_ACCESS_DENIED", {
        op: "privacy.auditEvent",
        retryable: false,
        message: "audit event contains a field outside the privacy-minimized schema",
      });
    }
  }
  assertPrivacyScanClean(document, { ...options, sensitiveKeys: ["tenantId", "sql", "row", "payload", "dataKey", "wrappedDataKey"] }, "privacy.auditEvent");
}

export function assertLogRecordPrivacy(record: LogRecord, options: PrivacyScanOptions = {}): void {
  assertPrivacyScanClean(record, { ...options, sensitiveKeys: ["tenantId", "sql", "row", "payload", "dataKey", "wrappedDataKey"] }, "privacy.logRecord");
}

export function assertMetricLabelsPrivacy(labels: Readonly<Record<string, string>>, options: PrivacyScanOptions = {}): void {
  assertPrivacyScanClean(labels, { ...options, sensitiveKeys: ["tenantId", "tenant", "subject", "sql", "payload"] }, "privacy.metricLabels");
}

export function privacyEvidenceHash(value: JsonValue | JsonObject): string {
  return createHash("sha256").update(canonicalJson(value as JsonValue), "utf8").digest("hex");
}

function hmacDownloadGrant(secret: Uint8Array, payload: string): Uint8Array {
  return new Uint8Array(createHmac("sha256", secret).update(payload, "utf8").digest());
}

function base64url(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString("base64url");
}

function unbase64url(value: string): Uint8Array {
  if (!/^[A-Za-z0-9_-]+$/.test(value)) {
    throw new TenantDbError("ARTIFACT_ACCESS_DENIED", { op: "downloadGrantProof.validate", retryable: false, message: "download grant proof is malformed" });
  }
  return new Uint8Array(Buffer.from(value, "base64url"));
}

export interface DownloadGrantProofPayload {
  readonly grantId: string;
  readonly exportId: string;
  readonly tenantKey: string;
  readonly requesterRef: string;
  readonly expiresAt: string;
}

/** Create a compact HMAC-scoped proof for adapters that mediate signed download URLs. */
export function createDownloadGrantProof(payload: DownloadGrantProofPayload, secret: Uint8Array): string {
  if (secret.length < 32) {
    throw new TenantDbError("ARTIFACT_ACCESS_DENIED", { op: "downloadGrantProof.create", retryable: false, message: "download grant proof secret must be at least 32 bytes" });
  }
  assertPrivacyScanClean(payload, { sensitiveKeys: ["tenantId"] }, "downloadGrantProof.create");
  const body = base64url(new TextEncoder().encode(canonicalJson(payload as unknown as JsonObject)));
  const signature = base64url(hmacDownloadGrant(secret, body));
  return `${body}.${signature}`;
}

export function validateDownloadGrantProof(
  proof: string,
  secret: Uint8Array,
  expected: Partial<Pick<DownloadGrantProofPayload, "grantId" | "exportId" | "tenantKey" | "requesterRef">> = {},
): DownloadGrantProofPayload {
  const parts = proof.split(".");
  if (parts.length !== 2 || parts[0]!.length === 0 || parts[1]!.length === 0 || secret.length < 32) {
    throw new TenantDbError("ARTIFACT_ACCESS_DENIED", { op: "downloadGrantProof.validate", retryable: false, message: "download grant proof is malformed" });
  }
  const expectedSignature = hmacDownloadGrant(secret, parts[0]!);
  const actualSignature = unbase64url(parts[1]!);
  if (actualSignature.length !== expectedSignature.length || !timingSafeEqual(actualSignature, expectedSignature)) {
    throw new TenantDbError("ARTIFACT_ACCESS_DENIED", { op: "downloadGrantProof.validate", retryable: false, message: "download grant proof signature is invalid" });
  }
  let decoded: unknown;
  try {
    decoded = JSON.parse(Buffer.from(parts[0]!, "base64url").toString("utf8"));
  } catch {
    throw new TenantDbError("ARTIFACT_ACCESS_DENIED", { op: "downloadGrantProof.validate", retryable: false, message: "download grant proof payload is malformed" });
  }
  if (!isPlainObject(decoded)) {
    throw new TenantDbError("ARTIFACT_ACCESS_DENIED", { op: "downloadGrantProof.validate", retryable: false, message: "download grant proof payload is not an object" });
  }
  const payload = decoded as unknown as DownloadGrantProofPayload;
  for (const key of ["grantId", "exportId", "tenantKey", "requesterRef", "expiresAt"] as const) {
    if (typeof payload[key] !== "string" || payload[key].length === 0) {
      throw new TenantDbError("ARTIFACT_ACCESS_DENIED", { op: "downloadGrantProof.validate", retryable: false, message: "download grant proof payload is incomplete" });
    }
    const expectedValue = expected[key as keyof typeof expected];
    if (expectedValue !== undefined && payload[key] !== expectedValue) {
      throw new TenantDbError("ARTIFACT_ACCESS_DENIED", { op: "downloadGrantProof.validate", retryable: false, message: "download grant proof scope does not match" });
    }
  }
  return payload;
}
