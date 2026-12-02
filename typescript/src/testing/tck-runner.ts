import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { hexToBytes, bytesToHex, bytesToBase64Url } from "../core/bytes.js";
import {
  CanonicalJsonError,
  canonicalJson,
  parseCanonicalJson,
  parseJsonWithDuplicateDetection,
  type JsonObject,
  type JsonValue,
} from "../core/canonical-json.js";
import {
  assertOperationCanStart,
  CallOptionsValidationError,
  createOperationDeadline,
  OperationDeadline,
} from "../core/call-options.js";
import {
  deserializeTenantDbError,
  ErrorWireValidationError,
  serializeTenantDbError,
  TenantDbError,
} from "../core/errors.js";
import {
  computeVirtualShard,
  deriveSqliteQueryPhysicalShard,
  IdentifierValidationError,
  parseDatabaseId,
  parseSchemaFingerprint,
  parseTenantKey,
  parseVirtualShardId,
  sha256First8beModV,
} from "../core/ids.js";
import {
  recordCodecs,
  RecordValidationError,
  type RecordCodecName,
} from "../core/records.js";
import {
  decodeTdba1Envelope,
  deserializeTdba1Header,
  encodeTdba1Envelope,
  inspectZstdFrameBlockTypes,
  TDBA1_MAX_HEADER_BYTES,
  TDBA1_PREFIX_LENGTH,
  type Tdba1CodecOptions,
  type Tdba1EncryptionMaterial,
} from "../core/tdba1.js";
import { validateTdbtar1Archive } from "../core/tdbtar1.js";
import { parseUtcTimestamp, TimestampValidationError } from "../core/timestamps.js";
import { FakeClock } from "./fake-clock.js";

export interface ConformanceVector {
  readonly id: string;
  readonly specRef: string;
  readonly phase: string;
  readonly capability: string;
  readonly mode: string;
  readonly backend: string;
  readonly deploymentProfile: string;
  readonly languages: readonly string[];
  readonly setup: JsonObject;
  readonly operations: readonly JsonObject[];
  readonly expected: JsonObject;
}

export type TckResult =
  | { readonly status: "ok"; readonly value: JsonValue }
  | { readonly status: "error"; readonly error: JsonObject };

export interface OperationOutcome {
  readonly index: number;
  readonly operation: string;
  readonly status: "pass" | "fail";
  readonly actual: TckResult;
  readonly expected: TckResult;
}

export interface VectorOutcome {
  readonly vectorId: string;
  readonly status: "pass" | "fail";
  readonly operations: readonly OperationOutcome[];
}

export interface MachineReadableTckReport {
  readonly reportVersion: 1;
  readonly phase: string;
  readonly status: "pass" | "fail";
  readonly vectorCount: number;
  readonly passed: number;
  readonly failed: number;
  readonly skipped: number;
  readonly outcomes: readonly VectorOutcome[];
}

export interface VectorSelection {
  readonly phase?: string;
  readonly capability?: string | readonly string[];
  readonly mode?: string;
  readonly backend?: string;
  readonly deploymentProfile?: string;
  readonly language?: string;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function requiredObject(value: unknown, label: string): Record<string, unknown> {
  if (!isObject(value)) {
    throw new TypeError(`${label} must be an object`);
  }
  return value;
}

function requiredString(value: unknown, label: string): string {
  if (typeof value !== "string") {
    throw new TypeError(`${label} must be a string`);
  }
  return value;
}

function requiredNumber(value: unknown, label: string): number {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw new TypeError(`${label} must be a finite number`);
  }
  return value;
}

function ok(value: JsonValue): TckResult {
  return { status: "ok", value };
}

function normalizeError(error: unknown): TckResult {
  if (error instanceof TenantDbError) {
    return { status: "error", error: { code: error.code } };
  }
  if (error instanceof RecordValidationError) {
    return { status: "error", error: { kind: error.reason } };
  }
  if (
    error instanceof CanonicalJsonError ||
    error instanceof ErrorWireValidationError ||
    error instanceof IdentifierValidationError ||
    error instanceof TimestampValidationError ||
    error instanceof CallOptionsValidationError
  ) {
    return { status: "error", error: { kind: error.kind } };
  }
  if (typeof error === "object" && error !== null && "kind" in error && typeof (error as { kind?: unknown }).kind === "string") {
    return { status: "error", error: { kind: (error as { kind: string }).kind } };
  }
  return { status: "error", error: { kind: "unexpected-error" } };
}

function stableCompare(left: JsonValue, right: JsonValue): boolean {
  return canonicalJson(left) === canonicalJson(right);
}

function outcomeEquals(actual: TckResult, expected: TckResult): boolean {
  return stableCompare(actual as unknown as JsonValue, expected as unknown as JsonValue);
}

function encryptionMaterial(operation: Record<string, unknown>): Tdba1EncryptionMaterial | undefined {
  if (operation.dataKeyHex === undefined) {
    return undefined;
  }
  return {
    dataKey: hexToBytes(requiredString(operation.dataKeyHex, "dataKeyHex")),
    nonce: hexToBytes(requiredString(operation.nonceHex, "nonceHex")),
  };
}

const MAX_GENERATED_HEADER_STRING_BYTES = 4 * TDBA1_MAX_HEADER_BYTES;

function expandedTdba1Header(operation: Record<string, unknown>): unknown {
  const header = requiredObject(operation.header, "operation.header");
  const directivesValue = operation.expandHeaderStrings;
  if (directivesValue === undefined) {
    return header;
  }
  const directives = requiredObject(directivesValue, "operation.expandHeaderStrings");
  const expanded: Record<string, unknown> = { ...header };
  for (const [field, directiveValue] of Object.entries(directives)) {
    if (expanded[field] !== undefined) {
      throw new TypeError(`expandHeaderStrings.${field} conflicts with an explicit header field`);
    }
    const directive = requiredObject(directiveValue, `expandHeaderStrings.${field}`);
    for (const key of Object.keys(directive)) {
      if (!["prefix", "repeat", "repeatCount"].includes(key)) {
        throw new TypeError(`expandHeaderStrings.${field} has unknown member ${key}`);
      }
    }
    const prefix = requiredString(directive.prefix, `expandHeaderStrings.${field}.prefix`);
    const repeat = requiredString(directive.repeat, `expandHeaderStrings.${field}.repeat`);
    const repeatCount = requiredNumber(directive.repeatCount, `expandHeaderStrings.${field}.repeatCount`);
    const repeatByteLength = new TextEncoder().encode(repeat).length;
    if (!Number.isSafeInteger(repeatCount) || repeatCount < 0 || repeatByteLength === 0 || repeatCount * repeatByteLength > MAX_GENERATED_HEADER_STRING_BYTES) {
      throw new TypeError(`expandHeaderStrings.${field} must generate at most ${MAX_GENERATED_HEADER_STRING_BYTES} bytes`);
    }
    expanded[field] = prefix + repeat.repeat(repeatCount);
  }
  return expanded;
}

function tdba1Options(operation: Record<string, unknown>): Tdba1CodecOptions {
  const material = encryptionMaterial(operation);
  const options: {
    encryptionMaterial?: Tdba1EncryptionMaterial;
    maxEncryptedPayloadBytes?: bigint;
  } = {};
  if (material !== undefined) {
    options.encryptionMaterial = material;
  }
  if (operation.maxEncryptedPayloadBytes !== undefined) {
    const lexical = requiredString(operation.maxEncryptedPayloadBytes, "maxEncryptedPayloadBytes");
    if (!/^(?:0|[1-9]\d*)$/.test(lexical)) {
      throw new TypeError("maxEncryptedPayloadBytes must be a canonical nonnegative decimal string");
    }
    options.maxEncryptedPayloadBytes = BigInt(lexical);
  }
  return options;
}

function simulatePrestart(operation: Record<string, unknown>): JsonValue {
  const controller = new AbortController();
  if (operation.signalAborted === true) {
    controller.abort();
  }
  const options: Record<string, unknown> = { signal: controller.signal };
  if (operation.deadlineMs !== undefined) {
    options.deadlineMs = requiredNumber(operation.deadlineMs, "deadlineMs");
  }
  let sideEffectCount = 0;
  try {
    assertOperationCanStart(options as unknown as import("../core/call-options.js").CallOptions, "tck.simulatedOperation");
    sideEffectCount += 1;
    return { outcome: "completed", sideEffectCount };
  } catch (error) {
    if (error instanceof TenantDbError) {
      return { outcome: "error", code: error.code, sideEffectCount };
    }
    throw error;
  }
}

function deadlineCheck(operation: Record<string, unknown>): JsonValue {
  const clock = new FakeClock(requiredNumber(operation.startMs ?? 0, "startMs"));
  const deadline: OperationDeadline | undefined = createOperationDeadline(
    { deadlineMs: requiredNumber(operation.deadlineMs, "deadlineMs") },
    clock,
  );
  const check = (): string => {
    try {
      deadline?.check("tck.deadlineCheck");
      return "ok";
    } catch (error) {
      if (error instanceof TenantDbError) {
        return error.code;
      }
      throw error;
    }
  };
  const before = check();
  clock.advance(requiredNumber(operation.advanceMs, "advanceMs"));
  const after = check();
  return { before, advanceMs: requiredNumber(operation.advanceMs, "advanceMs"), after };
}

function hashIdentifier(operation: Record<string, unknown>): JsonValue {
  const virtualShardCount = requiredNumber(operation.virtualShardCount, "virtualShardCount");
  const kind = requiredString(operation.inputKind, "inputKind");
  if (kind === "TenantId") {
    return { shardId: computeVirtualShard(requiredString(operation.input, "input"), virtualShardCount) };
  }
  let canonicalInput: string;
  switch (kind) {
    case "TenantKey":
      canonicalInput = parseTenantKey(operation.input);
      break;
    case "DatabaseId":
      canonicalInput = parseDatabaseId(operation.input);
      break;
    case "SchemaFingerprint":
      canonicalInput = parseSchemaFingerprint(operation.input);
      break;
    case "VirtualShardId":
      canonicalInput = String(parseVirtualShardId(requiredNumber(operation.input, "input"), virtualShardCount));
      break;
    default:
      throw new TypeError(`unsupported inputKind ${kind}`);
  }
  return { shardId: sha256First8beModV(new TextEncoder().encode(canonicalInput), virtualShardCount) };
}

function executeOperation(operationDocument: JsonObject, vector: ConformanceVector): TckResult {
  void vector;
  try {
    const operation = requiredObject(operationDocument, "operation");
    const op = requiredString(operation.op, "operation.op");
    switch (op) {
      case "canonicalize-json":
        return ok({ json: canonicalJson(operation.input as JsonValue) });
      case "parse-canonical-json":
        return ok({ value: parseCanonicalJson(requiredString(operation.text, "text")) });
      case "validate-record": {
        const recordType = requiredString(operation.recordType, "recordType") as RecordCodecName;
        const codec = recordCodecs[recordType];
        if (codec === undefined) {
          throw new TypeError(`unknown recordType ${recordType}`);
        }
        const internal = codec.deserialize(operation.document);
        const wire = codec.serialize(internal as never);
        return ok({ wire: wire as unknown as JsonValue, canonical: canonicalJson(wire) });
      }
      case "validate-timestamp": {
        const timestamp = parseUtcTimestamp(operation.input);
        return ok({ valid: true, timestamp });
      }
      case "hash-virtual-shard":
        return ok(hashIdentifier(operation));
      case "derive-physical-shard": {
        const derived = deriveSqliteQueryPhysicalShard(
          requiredNumber(operation.shardId, "shardId"),
          requiredNumber(operation.queryPhysicalShardGroupSize, "queryPhysicalShardGroupSize"),
        );
        return ok({
          physicalShardIndex: derived.physicalShardIndex,
          databaseId: derived.databaseId,
          firstShardId: derived.firstShardId,
        });
      }
      case "serialize-error": {
        const error = deserializeTenantDbError(operation.error);
        return ok({ wire: serializeTenantDbError(error) as unknown as JsonValue });
      }
      case "deserialize-error": {
        const error = deserializeTenantDbError(operation.error);
        return ok({ wire: serializeTenantDbError(error) as unknown as JsonValue, code: error.code, retryable: error.retryable });
      }
      case "simulate-prestart":
        return ok(simulatePrestart(operation));
      case "deadline-check":
        return ok(deadlineCheck(operation));
      case "encode-tdba1": {
        const header = deserializeTdba1Header(expandedTdba1Header(operation));
        const encoded = encodeTdba1Envelope(
          header,
          hexToBytes(requiredString(operation.payloadHex, "payloadHex")),
          tdba1Options(operation),
        );
        return ok({
          envelopeHex: bytesToHex(encoded.bytes),
          headerCanonicalJson: encoded.headerCanonicalJson,
          headerByteLength: encoded.headerByteLength,
          storedByteLength: encoded.storedByteLength.toString(),
          storedSha256: encoded.storedSha256,
        });
      }
      case "decode-tdba1": {
        const decoded = decodeTdba1Envelope(
          hexToBytes(requiredString(operation.envelopeHex, "envelopeHex")),
          tdba1Options(operation),
        );
        return ok({
          payloadHex: bytesToHex(decoded.payload),
          headerCanonicalJson: decoded.headerCanonicalJson,
          headerByteLength: decoded.headerByteLength,
          storedByteLength: decoded.storedByteLength.toString(),
          storedSha256: decoded.storedSha256,
        });
      }
      case "roundtrip-tdba1": {
        const header = deserializeTdba1Header(expandedTdba1Header(operation));
        const payload = hexToBytes(requiredString(operation.payloadHex, "payloadHex"));
        const options = tdba1Options(operation);
        const encoded = encodeTdba1Envelope(header, payload, options);
        const storedPayload = encoded.bytes.slice(TDBA1_PREFIX_LENGTH + encoded.headerByteLength);
        const blockTypes = header.compression === "zstd" && header.encryption === undefined
          ? inspectZstdFrameBlockTypes(storedPayload)
          : [];
        const decoded = decodeTdba1Envelope(encoded.bytes, options);
        return ok({
          payloadHex: bytesToHex(decoded.payload),
          usesCompressedZstdBlock: blockTypes.includes("compressed"),
        });
      }
      case "validate-tdbtar1": {
        const archive = new Uint8Array(Buffer.from(requiredString(operation.archiveBase64, "archiveBase64"), "base64"));
        const result = validateTdbtar1Archive(archive);
        return ok({
          valid: true,
          byteLength: result.byteLength,
          entries: result.entries.map((entry) => ({
            name: entry.name,
            byteLength: entry.byteLength,
            dataOffset: entry.dataOffset,
          })),
        });
      }
      default:
        throw new TypeError(`unknown TCK operation ${op}`);
    }
  } catch (error) {
    return normalizeError(error);
  }
}

function matrixValueMatches(actual: string, selected: string | undefined, neutral: string): boolean {
  return selected === undefined || actual === selected || actual === "all" || actual === neutral;
}

export function vectorMatchesSelection(vector: ConformanceVector, selection: VectorSelection): boolean {
  if (selection.phase !== undefined && vector.phase !== selection.phase) {
    return false;
  }
  if (selection.capability !== undefined) {
    const capabilities = typeof selection.capability === "string" ? [selection.capability] : selection.capability;
    if (!capabilities.includes(vector.capability)) {
      return false;
    }
  }
  if (selection.language !== undefined && !vector.languages.includes(selection.language)) {
    return false;
  }
  return matrixValueMatches(vector.mode, selection.mode, "not-applicable")
    && matrixValueMatches(vector.backend, selection.backend, "backend-neutral")
    && matrixValueMatches(vector.deploymentProfile, selection.deploymentProfile, "profile-neutral");
}

function normalizeSelection(selection: string | VectorSelection | undefined): VectorSelection {
  if (selection === undefined) {
    return {};
  }
  return typeof selection === "string" ? { phase: selection } : selection;
}

function validateVectorDocument(value: unknown, fileLabel: string): ConformanceVector {
  const object = requiredObject(value, `${fileLabel} vector`);
  const requiredFields = [
    "id",
    "specRef",
    "phase",
    "capability",
    "mode",
    "backend",
    "deploymentProfile",
    "languages",
    "setup",
    "operations",
    "expected",
  ] as const;
  for (const field of requiredFields) {
    if (!(field in object)) {
      throw new TypeError(`${fileLabel} vector is missing required field ${field}`);
    }
  }
  for (const field of Object.keys(object)) {
    if (!requiredFields.includes(field as (typeof requiredFields)[number])) {
      throw new TypeError(`${fileLabel} vector has unknown top-level field ${field}`);
    }
  }
  for (const field of ["id", "specRef", "phase", "capability", "mode", "backend", "deploymentProfile"]) {
    requiredString(object[field], `${fileLabel}.${field}`);
  }
  if (!Array.isArray(object.languages) || object.languages.some((language) => typeof language !== "string")) {
    throw new TypeError(`${fileLabel}.languages must be a string array`);
  }
  requiredObject(object.setup, `${fileLabel}.setup`);
  if (!Array.isArray(object.operations) || object.operations.some((operation) => !isObject(operation) || typeof operation.op !== "string")) {
    throw new TypeError(`${fileLabel}.operations must be an array of objects with string op discriminators`);
  }
  const expected = requiredObject(object.expected, `${fileLabel}.expected`);
  if (!Array.isArray(expected.results) || expected.results.some((result) => !isObject(result) || (result.status !== "ok" && result.status !== "error"))) {
    throw new TypeError(`${fileLabel}.expected.results must be an array of typed result objects`);
  }
  return object as unknown as ConformanceVector;
}

export async function loadVectorFile(path: string): Promise<readonly ConformanceVector[]> {
  const text = await readFile(path, "utf8");
  const parsed = parseJsonWithDuplicateDetection(text);
  const documents = Array.isArray(parsed) ? parsed : [parsed];
  return documents.map((document, index) => validateVectorDocument(document, `${path}[${index}]`));
}

export async function loadVectorDirectory(path: string): Promise<readonly ConformanceVector[]> {
  const names = (await readdir(path)).filter((name) => name.endsWith(".json")).sort();
  const vectors: ConformanceVector[] = [];
  const seenIds = new Set<string>();
  for (const name of names) {
    for (const vector of await loadVectorFile(join(path, name))) {
      if (seenIds.has(vector.id)) {
        throw new TypeError(`duplicate conformance vector id ${vector.id} in ${path}`);
      }
      seenIds.add(vector.id);
      vectors.push(vector);
    }
  }
  return vectors;
}

function missingExpectedResult(): TckResult {
  return { status: "error", error: { kind: "missing-expected-result" } };
}

export function runVector(vector: ConformanceVector): VectorOutcome {
  const expectedResults = vector.expected.results;
  const outcomes: OperationOutcome[] = [];
  const count = Math.max(vector.operations.length, Array.isArray(expectedResults) ? expectedResults.length : 0);
  for (let index = 0; index < count; index += 1) {
    const operationDocument = vector.operations[index];
    const expected = ((Array.isArray(expectedResults) ? expectedResults[index] : undefined) as TckResult | undefined) ?? missingExpectedResult();
    if (operationDocument === undefined) {
      outcomes.push({
        index,
        operation: "<missing>",
        status: "fail",
        actual: { status: "error", error: { kind: "missing-operation" } },
        expected,
      });
      continue;
    }
    const actual = executeOperation(operationDocument, vector);
    const operationName = typeof operationDocument.op === "string" ? operationDocument.op : "<invalid>";
    outcomes.push({
      index,
      operation: operationName,
      status: outcomeEquals(actual, expected) ? "pass" : "fail",
      actual,
      expected,
    });
  }
  const failed = outcomes.filter((outcome) => outcome.status === "fail").length;
  return {
    vectorId: vector.id,
    status: failed === 0 ? "pass" : "fail",
    operations: outcomes,
  };
}

export function runVectors(
  vectors: readonly ConformanceVector[],
  selection: string | VectorSelection | undefined = { phase: "core-0", language: "typescript" },
): MachineReadableTckReport {
  const normalizedSelection = normalizeSelection(selection);
  const selected: ConformanceVector[] = [];
  let skipped = 0;
  for (const vector of vectors) {
    if (vectorMatchesSelection(vector, normalizedSelection)) {
      selected.push(vector);
    } else {
      skipped += 1;
    }
  }
  selected.sort((left, right) => (left.id < right.id ? -1 : left.id > right.id ? 1 : 0));
  const outcomes = selected.map((vector) => runVector(vector));
  const passed = outcomes.filter((outcome) => outcome.status === "pass").length;
  return {
    reportVersion: 1,
    phase: normalizedSelection.phase ?? "unselected",
    status: passed === outcomes.length ? "pass" : "fail",
    vectorCount: outcomes.length,
    passed,
    failed: outcomes.length - passed,
    skipped,
    outcomes,
  };
}

export async function runVectorDirectory(
  path: string,
  selection: string | VectorSelection | undefined = { phase: "core-0", language: "typescript" },
): Promise<MachineReadableTckReport> {
  return runVectors(await loadVectorDirectory(path), selection);
}

export function machineReadableReportJson(report: MachineReadableTckReport): string {
  return `${canonicalJson(report as unknown as JsonValue)}\n`;
}

export function base64UrlEncodeBytesForVector(value: Uint8Array): string {
  return bytesToBase64Url(value);
}
