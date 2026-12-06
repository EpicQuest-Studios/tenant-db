import { createHash } from "node:crypto";
import type { CallOptions } from "../core/call-options.js";
import { assertOperationCanStart } from "../core/call-options.js";
import { canonicalJson, parseCanonicalJsonBytes, parseJsonWithDuplicateDetection, type JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import { tenantArtifactManifestCodec, type ArtifactLocator, type TenantArtifactManifest, type TenantArtifactManifestHeader } from "../core/records.js";
import { deserializeTdba1Header, TDBA1_MAGIC_BYTES, TDBA1_MAX_HEADER_BYTES, TDBA1_PREFIX_LENGTH } from "../core/tdba1.js";
import { bytesEqual, concatBytes } from "../core/bytes.js";
import type { ArtifactDeletionRequest, ArtifactDeletionReceipt, ArtifactVerificationResult, ArtifactWithStream, TransferTransport } from "../core/ports.js";

export type ObjectStoreBody = Uint8Array | AsyncIterable<Uint8Array>;

export interface ObjectStorePutRequest {
  readonly key: string;
  readonly body: ObjectStoreBody;
  readonly metadata?: JsonObject;
  readonly contentType?: string;
  /** Atomic create-only publication. Backends without support must fail rather than overwrite. */
  readonly ifNoneMatch?: "*";
}

export interface ObjectStorePutResult {
  readonly key: string;
  readonly versionId: string;
  readonly etag: string;
  readonly byteLength: bigint;
}

export interface ObjectStoreObjectVersion {
  readonly key: string;
  readonly versionId: string;
  readonly etag?: string;
  readonly byteLength?: bigint;
  readonly deleteMarker: boolean;
  readonly lastModifiedMs: number;
  readonly metadata?: JsonObject;
}

export interface ObjectStoreObject {
  readonly key: string;
  readonly versionId: string;
  readonly etag: string;
  readonly byteLength: bigint;
  readonly metadata?: JsonObject;
  readonly body: AsyncIterable<Uint8Array>;
}

export interface ObjectStoreMultipartUpload {
  readonly key: string;
  readonly uploadId: string;
  readonly createdAtMs: number;
  readonly metadata?: JsonObject;
}

export interface ObjectStoreMultipartPart {
  readonly partNumber: number;
  readonly etag: string;
  readonly byteLength: bigint;
}

/** Dependency-free S3-shaped object storage boundary used by ObjectStorageArtifactTransport. */
/** Retention/legal-hold policy consulted before destructive object cleanup. */
export interface ArtifactRetentionPolicy {
  isDeletionBlocked(locator: ArtifactLocator, deletionRequest: ArtifactDeletionRequest): Promise<boolean>;
}

export interface ObjectStoreBackend {
  putObject(request: ObjectStorePutRequest): Promise<ObjectStorePutResult>;
  getObject(key: string, versionId?: string): Promise<ObjectStoreObject | undefined>;
  listObjectVersions(prefix?: string): Promise<readonly ObjectStoreObjectVersion[]>;
  deleteObject(key: string, versionId?: string): Promise<void>;
  createMultipartUpload(key: string, options?: { readonly metadata?: JsonObject; readonly ifNoneMatch?: "*" }): Promise<ObjectStoreMultipartUpload>;
  uploadPart(key: string, uploadId: string, partNumber: number, body: ObjectStoreBody): Promise<ObjectStoreMultipartPart>;
  completeMultipartUpload(key: string, uploadId: string, parts: readonly ObjectStoreMultipartPart[]): Promise<ObjectStorePutResult>;
  /** Optional server-side copy. Implementations must honor ifNoneMatch or fail closed. */
  copyObject?(sourceKey: string, targetKey: string, options?: { readonly sourceVersionId?: string; readonly ifNoneMatch?: "*" }): Promise<ObjectStorePutResult>;
  abortMultipartUpload(key: string, uploadId: string): Promise<void>;
  listMultipartUploads(prefix?: string): Promise<readonly ObjectStoreMultipartUpload[]>;
}

export class ObjectStoreBackendConflictError extends Error {
  readonly code = "object-store-conflict";
  constructor(message: string) {
    super(message);
    this.name = "ObjectStoreBackendConflictError";
  }
}

async function collectBody(body: ObjectStoreBody): Promise<Uint8Array> {
  if (body instanceof Uint8Array) return new Uint8Array(body);
  const chunks: Uint8Array[] = [];
  let length = 0;
  for await (const chunk of body) {
    if (!(chunk instanceof Uint8Array)) throw new TypeError("object-store bodies must yield Uint8Array chunks");
    chunks.push(new Uint8Array(chunk));
    length += chunk.length;
  }
  const out = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.length;
  }
  return out;
}

function sha256Hex(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex");
}

interface InMemoryVersion extends ObjectStoreObjectVersion {
  readonly bytes?: Uint8Array;
}

interface InMemoryUpload extends ObjectStoreMultipartUpload {
  readonly parts: Map<number, { readonly bytes: Uint8Array; readonly etag: string }>;
  readonly ifNoneMatch?: "*" | undefined;
  aborted: boolean;
}

/**
 * Deterministic in-memory S3-compatible backend for portable unit/conformance
 * tests. It models atomic create-only publication, object versions, delete
 * markers, multipart visibility, and abort semantics without network access.
 */
export class InMemoryObjectStoreBackend implements ObjectStoreBackend {
  private readonly objects = new Map<string, InMemoryVersion[]>();
  private readonly uploads = new Map<string, InMemoryUpload>();
  private versionCounter = 0;
  private uploadCounter = 0;
  private readonly now: () => number;

  constructor(options: { readonly now?: () => number } = {}) {
    this.now = options.now ?? (() => 1_700_000_000_000);
  }

  private nextVersionId(): string {
    this.versionCounter += 1;
    return this.versionCounter.toString(10).padStart(12, "0");
  }

  private currentVersion(key: string): InMemoryVersion | undefined {
    return this.objects.get(key)?.[0];
  }

  private assertCreateAllowed(key: string, ifNoneMatch: "*" | undefined): void {
    const current = this.currentVersion(key);
    if (ifNoneMatch === "*" && current !== undefined && !current.deleteMarker) {
      throw new ObjectStoreBackendConflictError(`object already exists: ${key}`);
    }
  }

  private insertVersion(key: string, version: InMemoryVersion): void {
    const versions = this.objects.get(key) ?? [];
    versions.unshift(version);
    this.objects.set(key, versions);
  }

  async putObject(request: ObjectStorePutRequest): Promise<ObjectStorePutResult> {
    this.assertCreateAllowed(request.key, request.ifNoneMatch);
    const bytes = await collectBody(request.body);
    const result = {
      key: request.key,
      versionId: this.nextVersionId(),
      etag: sha256Hex(bytes),
      byteLength: BigInt(bytes.length),
    };
    this.insertVersion(request.key, {
      ...result,
      deleteMarker: false,
      lastModifiedMs: this.now(),
      ...(request.metadata === undefined ? {} : { metadata: request.metadata }),
      bytes,
    });
    return result;
  }

  async getObject(key: string, versionId?: string): Promise<ObjectStoreObject | undefined> {
    const versions = this.objects.get(key) ?? [];
    const version = versionId === undefined ? versions[0] : versions.find((candidate) => candidate.versionId === versionId);
    if (version === undefined || version.deleteMarker || version.bytes === undefined) return undefined;
    const bytes = new Uint8Array(version.bytes);
    return {
      key,
      versionId: version.versionId,
      etag: version.etag ?? sha256Hex(bytes),
      byteLength: BigInt(bytes.length),
      ...(version.metadata === undefined ? {} : { metadata: version.metadata }),
      body: (async function* () { yield bytes; })(),
    };
  }

  async listObjectVersions(prefix = ""): Promise<readonly ObjectStoreObjectVersion[]> {
    const rows: ObjectStoreObjectVersion[] = [];
    for (const [key, versions] of this.objects.entries()) {
      if (!key.startsWith(prefix)) continue;
      for (const version of versions) {
        rows.push({
          key,
          versionId: version.versionId,
          ...(version.etag === undefined ? {} : { etag: version.etag }),
          ...(version.byteLength === undefined ? {} : { byteLength: version.byteLength }),
          deleteMarker: version.deleteMarker,
          lastModifiedMs: version.lastModifiedMs,
          ...(version.metadata === undefined ? {} : { metadata: version.metadata }),
        });
      }
    }
    rows.sort((left, right) => left.key.localeCompare(right.key) || right.versionId.localeCompare(left.versionId));
    return rows;
  }

  async deleteObject(key: string, versionId?: string): Promise<void> {
    const versions = this.objects.get(key) ?? [];
    if (versionId !== undefined) {
      const index = versions.findIndex((candidate) => candidate.versionId === versionId);
      if (index >= 0) versions.splice(index, 1);
      if (versions.length === 0) this.objects.delete(key); else this.objects.set(key, versions);
      return;
    }
    this.insertVersion(key, {
      key,
      versionId: this.nextVersionId(),
      deleteMarker: true,
      lastModifiedMs: this.now(),
    });
  }

  async copyObject(sourceKey: string, targetKey: string, options: { readonly sourceVersionId?: string; readonly ifNoneMatch?: "*" } = {}): Promise<ObjectStorePutResult> {
    this.assertCreateAllowed(targetKey, options.ifNoneMatch);
    const source = await this.getObject(sourceKey, options.sourceVersionId);
    if (source === undefined) throw new ObjectStoreBackendConflictError(`copy source object is missing: ${sourceKey}`);
    const bytes = await collectBody(source.body);
    const result = { key: targetKey, versionId: this.nextVersionId(), etag: sha256Hex(bytes), byteLength: BigInt(bytes.length) };
    this.insertVersion(targetKey, { ...result, deleteMarker: false, lastModifiedMs: this.now(), bytes });
    return result;
  }

  async createMultipartUpload(key: string, options: { readonly metadata?: JsonObject; readonly ifNoneMatch?: "*" } = {}): Promise<ObjectStoreMultipartUpload> {
    this.assertCreateAllowed(key, options.ifNoneMatch);
    this.uploadCounter += 1;
    const upload: InMemoryUpload = {
      key,
      uploadId: `upload-${this.uploadCounter.toString(10).padStart(12, "0")}`,
      createdAtMs: this.now(),
      ...(options.metadata === undefined ? {} : { metadata: options.metadata }),
      parts: new Map(),
      ...(options.ifNoneMatch === undefined ? {} : { ifNoneMatch: options.ifNoneMatch }),
      aborted: false,
    };
    this.uploads.set(upload.uploadId, upload);
    const { parts: _parts, aborted: _aborted, ...publicUpload } = upload;
    return publicUpload;
  }

  private requiredUpload(key: string, uploadId: string): InMemoryUpload {
    const upload = this.uploads.get(uploadId);
    if (upload === undefined || upload.key !== key || upload.aborted) throw new ObjectStoreBackendConflictError("multipart upload is not open");
    return upload;
  }

  async uploadPart(key: string, uploadId: string, partNumber: number, body: ObjectStoreBody): Promise<ObjectStoreMultipartPart> {
    if (!Number.isSafeInteger(partNumber) || partNumber < 1 || partNumber > 10_000) throw new TypeError("multipart partNumber must be an integer in 1..10000");
    const upload = this.requiredUpload(key, uploadId);
    const bytes = await collectBody(body);
    if (bytes.length === 0) throw new ObjectStoreBackendConflictError("multipart parts must not be empty");
    const etag = sha256Hex(bytes);
    upload.parts.set(partNumber, { bytes, etag });
    return { partNumber, etag, byteLength: BigInt(bytes.length) };
  }

  async completeMultipartUpload(key: string, uploadId: string, parts: readonly ObjectStoreMultipartPart[]): Promise<ObjectStorePutResult> {
    const upload = this.requiredUpload(key, uploadId);
    this.assertCreateAllowed(key, upload.ifNoneMatch);
    if (parts.length === 0) throw new ObjectStoreBackendConflictError("multipart completion requires at least one part");
    const ordered = [...parts].sort((left, right) => left.partNumber - right.partNumber);
    for (let index = 0; index < ordered.length; index += 1) {
      if (ordered[index]?.partNumber !== index + 1) throw new ObjectStoreBackendConflictError("multipart completion parts must be contiguous from part 1");
    }
    let length = 0;
    const chunks: Uint8Array[] = [];
    for (const part of ordered) {
      const stored = upload.parts.get(part.partNumber);
      if (stored === undefined || stored.etag !== part.etag) throw new ObjectStoreBackendConflictError("multipart completion etag does not match uploaded part");
      chunks.push(stored.bytes);
      length += stored.bytes.length;
    }
    const bytes = new Uint8Array(length);
    let offset = 0;
    for (const chunk of chunks) {
      bytes.set(chunk, offset);
      offset += chunk.length;
    }
    this.uploads.delete(uploadId);
    const result = { key, versionId: this.nextVersionId(), etag: sha256Hex(bytes), byteLength: BigInt(bytes.length) };
    this.insertVersion(key, {
      ...result,
      deleteMarker: false,
      lastModifiedMs: this.now(),
      ...(upload.metadata === undefined ? {} : { metadata: upload.metadata }),
      bytes,
    });
    return result;
  }

  async abortMultipartUpload(key: string, uploadId: string): Promise<void> {
    const upload = this.uploads.get(uploadId);
    if (upload !== undefined && upload.key === key) {
      upload.aborted = true;
      this.uploads.delete(uploadId);
    }
  }

  async listMultipartUploads(prefix = ""): Promise<readonly ObjectStoreMultipartUpload[]> {
    return [...this.uploads.values()]
      .filter((upload) => !upload.aborted && upload.key.startsWith(prefix))
      .map((upload) => ({ key: upload.key, uploadId: upload.uploadId, createdAtMs: upload.createdAtMs, ...(upload.metadata === undefined ? {} : { metadata: upload.metadata }) }))
      .sort((left, right) => left.key.localeCompare(right.key) || left.uploadId.localeCompare(right.uploadId));
  }
}

function transportError(code: "ARTIFACT_NOT_FOUND" | "ARTIFACT_CORRUPT" | "ARTIFACT_ACCESS_DENIED" | "ARTIFACT_FORMAT_UNSUPPORTED" | "TRANSFER_FAILED", op: string, message: string, retryable = false): TenantDbError {
  return new TenantDbError(code, { op, backend: "transport", retryable, message });
}

function validArtifactId(artifactId: string, op: string): string {
  if (!/^[0-9a-f-]{36}$/.test(artifactId)) throw transportError("ARTIFACT_FORMAT_UNSUPPORTED", op, "artifactId must be canonical UUID text");
  return artifactId;
}

function artifactKey(artifactId: string): string {
  return `artifacts/${artifactId}.tdba`;
}

function manifestKey(artifactId: string): string {
  return `artifacts/${artifactId}.manifest.json`;
}

function stagingPrefix(artifactId: string): string {
  return `staging/${artifactId}/`;
}

function stagingArtifactKey(artifactId: string): string {
  return `${stagingPrefix(artifactId)}envelope.tdba`;
}

function joinKeyPrefix(prefix: string, key: string): string {
  return prefix.length === 0 ? key : `${prefix}/${key}`;
}

async function hashStream(stream: AsyncIterable<Uint8Array>): Promise<{ byteLength: bigint; sha256: string }> {
  const hash = createHash("sha256");
  let byteLength = 0n;
  for await (const chunk of stream) {
    if (!(chunk instanceof Uint8Array)) throw transportError("ARTIFACT_CORRUPT", "ObjectStorageArtifactTransport.hash", "artifact streams must yield Uint8Array chunks");
    hash.update(chunk);
    byteLength += BigInt(chunk.length);
  }
  return { byteLength, sha256: hash.digest("hex") };
}

async function readEmbeddedTdba1Header(stream: AsyncIterable<Uint8Array>): Promise<TenantArtifactManifestHeader> {
  const iterator = stream[Symbol.asyncIterator]();
  const chunks: Uint8Array[] = [];
  let buffered = 0;
  while (buffered < TDBA1_PREFIX_LENGTH) {
    const next = await iterator.next();
    if (next.done === true) throw transportError("ARTIFACT_CORRUPT", "ObjectStorageArtifactTransport.readHeader", "artifact is truncated before the tdba1 prefix");
    if (!(next.value instanceof Uint8Array)) throw transportError("ARTIFACT_CORRUPT", "ObjectStorageArtifactTransport.readHeader", "artifact streams must yield Uint8Array chunks");
    chunks.push(next.value);
    buffered += next.value.length;
  }
  let joined = concatBytes(...chunks);
  if (!bytesEqual(joined.slice(0, TDBA1_MAGIC_BYTES.length), TDBA1_MAGIC_BYTES)) {
    throw transportError("ARTIFACT_FORMAT_UNSUPPORTED", "ObjectStorageArtifactTransport.readHeader", "artifact magic is not TDBA1");
  }
  const headerLength = new DataView(joined.buffer, joined.byteOffset, joined.byteLength).getUint32(6, false);
  if (headerLength === 0 || headerLength > TDBA1_MAX_HEADER_BYTES) {
    throw transportError("ARTIFACT_CORRUPT", "ObjectStorageArtifactTransport.readHeader", "tdba1 header length is zero or exceeds the canonical bound");
  }
  while (buffered < TDBA1_PREFIX_LENGTH + headerLength) {
    const next = await iterator.next();
    if (next.done === true) throw transportError("ARTIFACT_CORRUPT", "ObjectStorageArtifactTransport.readHeader", "artifact is truncated inside the tdba1 header");
    if (!(next.value instanceof Uint8Array)) throw transportError("ARTIFACT_CORRUPT", "ObjectStorageArtifactTransport.readHeader", "artifact streams must yield Uint8Array chunks");
    chunks.push(next.value);
    buffered += next.value.length;
  }
  joined = concatBytes(...chunks);
  try {
    return deserializeTdba1Header(parseCanonicalJsonBytes(joined.slice(TDBA1_PREFIX_LENGTH, TDBA1_PREFIX_LENGTH + headerLength)));
  } catch (error) {
    if (error instanceof TenantDbError) throw error;
    throw transportError("ARTIFACT_CORRUPT", "ObjectStorageArtifactTransport.readHeader", error instanceof Error ? error.message : "tdba1 header is invalid");
  }
}

export interface ObjectStorageArtifactTransportOptions {
  readonly backend: ObjectStoreBackend;
  readonly bucket: string;
  /** Optional deployment namespace. The canonical cross-language default is no prefix. */
  readonly keyPrefix?: string;
  readonly multipartPartSizeBytes?: number;
  readonly retention?: ArtifactRetentionPolicy;
}

interface ObjectArtifactReference {
  readonly artifactId: string;
  readonly artifactKey: string;
  readonly artifactVersionId?: string | undefined;
  readonly manifestKey?: string | undefined;
  readonly manifestVersionId?: string | undefined;
}

/**
 * Canonical object-storage TransferTransport. Final immutable bytes live at
 * artifacts/{artifactId}.tdba with an optional manifest sidecar at
 * artifacts/{artifactId}.manifest.json; multipart bytes are staged below
 * staging/{artifactId}/ and are never servable artifact objects. Locators carry
 * the flat Go-compatible shape while retaining TS metadata compatibility.
 */
export class ObjectStorageArtifactTransport implements TransferTransport {
  private readonly prefix: string;
  private readonly partSize: number;

  constructor(private readonly options: ObjectStorageArtifactTransportOptions) {
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$/.test(options.bucket)) throw new TypeError("object artifact bucket must be a safe DNS-like name");
    this.prefix = (options.keyPrefix ?? "").replace(/^\/+|\/+$/g, "");
    if (this.prefix.includes("..") || this.prefix.includes("\\")) throw new TypeError("object artifact key prefix must be a safe relative prefix");
    this.partSize = options.multipartPartSizeBytes ?? 8 * 1024 * 1024;
    if (!Number.isSafeInteger(this.partSize) || this.partSize < 5 * 1024 * 1024) throw new TypeError("multipart part size must be at least 5 MiB");
  }

  private keys(artifactId: string, op: string): { artifactKey: string; manifestKey: string; stagingKey: string; stagingPrefix: string } {
    const id = validArtifactId(artifactId, op);
    return {
      artifactKey: joinKeyPrefix(this.prefix, artifactKey(id)),
      manifestKey: joinKeyPrefix(this.prefix, manifestKey(id)),
      stagingKey: joinKeyPrefix(this.prefix, stagingArtifactKey(id)),
      stagingPrefix: joinKeyPrefix(this.prefix, stagingPrefix(id)),
    };
  }

  private locatorString(locator: ArtifactLocator, name: "artifactId" | "key" | "versionId" | "manifestKey" | "manifestVersionId"): string | undefined {
    const direct = locator[name];
    if (typeof direct === "string") return direct;
    const metadataName = name === "key" ? "artifactKey" : name === "versionId" ? "artifactVersionId" : name;
    const metadataValue = locator.metadata?.[metadataName];
    return typeof metadataValue === "string" ? metadataValue : undefined;
  }

  private parseLocator(locator: ArtifactLocator, op: string): ObjectArtifactReference {
    const transport = locator.transport ?? locator.kind;
    if (transport !== "object-storage") throw transportError("ARTIFACT_NOT_FOUND", op, "artifact locator kind is not object-storage");
    const artifactId = this.locatorString(locator, "artifactId");
    const key = this.locatorString(locator, "key");
    if (artifactId === undefined || key === undefined) {
      throw transportError("ARTIFACT_NOT_FOUND", op, "object-storage artifact locator lacks canonical artifact identity/key fields");
    }
    validArtifactId(artifactId, op);
    const expected = this.keys(artifactId, op);
    if (key !== expected.artifactKey || key.includes("..")) {
      throw transportError("ARTIFACT_ACCESS_DENIED", op, "object-storage artifact key does not match the canonical artifact namespace");
    }
    const advertisedManifestKey = this.locatorString(locator, "manifestKey");
    if (advertisedManifestKey !== undefined && (advertisedManifestKey !== expected.manifestKey || advertisedManifestKey.includes(".."))) {
      throw transportError("ARTIFACT_ACCESS_DENIED", op, "object-storage manifest key does not match the canonical artifact namespace");
    }
    return {
      artifactId,
      artifactKey: key,
      artifactVersionId: this.locatorString(locator, "versionId"),
      ...(advertisedManifestKey === undefined ? {} : { manifestKey: advertisedManifestKey, manifestVersionId: this.locatorString(locator, "manifestVersionId") }),
    };
  }

  private locatorFor(artifactId: string, artifact: ObjectStorePutResult, manifest: ObjectStorePutResult, expected: TenantArtifactManifest): ArtifactLocator {
    return {
      transport: "object-storage",
      kind: "object-storage",
      backend: "s3",
      artifactId,
      key: artifact.key,
      versionId: artifact.versionId,
      manifestKey: manifest.key,
      manifestVersionId: manifest.versionId,
      uri: `s3://${this.options.bucket}/${artifact.key}`,
      objectVersion: artifact.versionId,
      metadata: {
        bucket: this.options.bucket,
        artifactId,
        artifactKey: artifact.key,
        artifactVersionId: artifact.versionId,
        manifestKey: manifest.key,
        manifestVersionId: manifest.versionId,
        storedByteLength: expected.storedByteLength.toString(),
        storedSha256: expected.storedSha256,
      },
    };
  }

  private async measuredObject(key: string, versionId?: string): Promise<{ readonly object: ObjectStoreObject; readonly byteLength: bigint; readonly sha256: string } | undefined> {
    const object = await this.options.backend.getObject(key, versionId);
    if (object === undefined) return undefined;
    const measured = await hashStream(object.body);
    return { object, ...measured };
  }

  private publicationResult(object: ObjectStoreObject): ObjectStorePutResult {
    return { key: object.key, versionId: object.versionId, etag: object.etag, byteLength: object.byteLength };
  }

  private async publishCopy(staging: ObjectStorePutResult, finalKey: string, expected: TenantArtifactManifest, op: string): Promise<ObjectStorePutResult> {
    const copy = this.options.backend.copyObject;
    try {
      if (copy !== undefined) {
        return await copy.call(this.options.backend, staging.key, finalKey, { sourceVersionId: staging.versionId, ifNoneMatch: "*" });
      }
      const staged = await this.options.backend.getObject(staging.key, staging.versionId);
      if (staged === undefined) throw transportError("ARTIFACT_CORRUPT", op, "verified multipart staging object disappeared before publication");
      return await this.options.backend.putObject({ key: finalKey, body: staged.body, ifNoneMatch: "*", contentType: "application/octet-stream" });
    } catch (error) {
      if (!(error instanceof ObjectStoreBackendConflictError)) throw error;
      const existing = await this.measuredObject(finalKey);
      if (existing !== undefined && existing.byteLength === expected.storedByteLength && existing.sha256 === expected.storedSha256) {
        return this.publicationResult(existing.object);
      }
      throw transportError("ARTIFACT_CORRUPT", op, "canonical artifact identity is occupied by divergent bytes");
    }
  }

  private async publishManifest(key: string, bytes: Uint8Array, artifactId: string, op: string): Promise<ObjectStorePutResult> {
    try {
      return await this.options.backend.putObject({ key, body: bytes, contentType: "application/json", ifNoneMatch: "*", metadata: { artifactId, publication: "manifest" } });
    } catch (error) {
      if (!(error instanceof ObjectStoreBackendConflictError)) throw error;
      const existing = await this.options.backend.getObject(key);
      if (existing !== undefined) {
        const existingBytes = await collectBody(existing.body);
        if (bytesEqual(existingBytes, bytes)) return this.publicationResult(existing);
      }
      throw transportError("ARTIFACT_CORRUPT", op, "canonical manifest identity is occupied by divergent metadata");
    }
  }

  private async deleteObjectVersions(prefix: string): Promise<number> {
    let count = 0;
    for (const version of await this.options.backend.listObjectVersions(prefix)) {
      await this.options.backend.deleteObject(version.key, version.versionId);
      count += 1;
    }
    return count;
  }

  async putArtifact(manifest: TenantArtifactManifest, stream: AsyncIterable<Uint8Array>, options?: CallOptions): Promise<ArtifactLocator> {
    const op = "ObjectStorageArtifactTransport.putArtifact";
    assertOperationCanStart(options, op);
    const validated = tenantArtifactManifestCodec.deserialize(tenantArtifactManifestCodec.serialize(manifest));
    const keys = this.keys(validated.artifactId, op);
    const upload = await this.options.backend.createMultipartUpload(keys.stagingKey, {
      metadata: { artifactId: validated.artifactId, publication: "multipart-staging" },
    });
    const hash = createHash("sha256");
    let byteLength = 0n;
    const parts: ObjectStoreMultipartPart[] = [];
    let stagedPublication: ObjectStorePutResult | undefined;
    let publishedArtifact: ObjectStorePutResult | undefined;
    let partNumber = 0;
    let pending = new Uint8Array(0);
    const flushPart = async (final: boolean): Promise<void> => {
      if (pending.length === 0 || (!final && pending.length < this.partSize)) return;
      const piece = pending;
      pending = new Uint8Array(0);
      partNumber += 1;
      parts.push(await this.options.backend.uploadPart(keys.stagingKey, upload.uploadId, partNumber, piece));
    };
    try {
      for await (const chunk of stream) {
        if (!(chunk instanceof Uint8Array)) throw transportError("ARTIFACT_CORRUPT", op, "artifact streams must yield Uint8Array chunks");
        hash.update(chunk);
        byteLength += BigInt(chunk.length);
        let offset = 0;
        while (offset < chunk.length) {
          const needed = this.partSize - pending.length;
          const take = Math.min(needed, chunk.length - offset);
          const next = new Uint8Array(pending.length + take);
          next.set(pending, 0);
          next.set(chunk.subarray(offset, offset + take), pending.length);
          pending = next;
          offset += take;
          if (pending.length === this.partSize) await flushPart(false);
        }
      }
      await flushPart(true);
      if (byteLength !== validated.storedByteLength || hash.digest("hex") !== validated.storedSha256) {
        throw transportError("ARTIFACT_CORRUPT", op, "artifact stream bytes do not match the immutable stored manifest measurements");
      }
      if (parts.length === 0) throw transportError("ARTIFACT_CORRUPT", op, "empty artifacts cannot be published");
      stagedPublication = await this.options.backend.completeMultipartUpload(keys.stagingKey, upload.uploadId, parts);
      const staged = await this.measuredObject(keys.stagingKey, stagedPublication.versionId);
      if (staged === undefined || staged.byteLength !== validated.storedByteLength || staged.sha256 !== validated.storedSha256) {
        throw transportError("ARTIFACT_CORRUPT", op, "multipart staging object failed independent byte verification");
      }
      publishedArtifact = await this.publishCopy(stagedPublication, keys.artifactKey, validated, op);
      const published = await this.measuredObject(keys.artifactKey, publishedArtifact.versionId);
      if (published === undefined || published.byteLength !== validated.storedByteLength || published.sha256 !== validated.storedSha256) {
        throw transportError("ARTIFACT_CORRUPT", op, "published object failed independent byte verification");
      }
      const manifestBytes = new TextEncoder().encode(canonicalJson(tenantArtifactManifestCodec.serialize(validated)));
      const manifestPublication = await this.publishManifest(keys.manifestKey, manifestBytes, validated.artifactId, op);
      await this.deleteObjectVersions(keys.stagingPrefix).catch(() => undefined);
      return this.locatorFor(validated.artifactId, publishedArtifact, manifestPublication, validated);
    } catch (error) {
      await this.options.backend.abortMultipartUpload(keys.stagingKey, upload.uploadId).catch(() => undefined);
      if (stagedPublication !== undefined) await this.options.backend.deleteObject(stagedPublication.key, stagedPublication.versionId).catch(() => undefined);
      if (publishedArtifact !== undefined) await this.options.backend.deleteObject(publishedArtifact.key, publishedArtifact.versionId).catch(() => undefined);
      if (error instanceof ObjectStoreBackendConflictError) throw transportError("TRANSFER_FAILED", op, error.message);
      throw error;
    }
  }

  async getArtifact(locator: ArtifactLocator, options?: CallOptions): Promise<ArtifactWithStream> {
    const op = "ObjectStorageArtifactTransport.getArtifact";
    assertOperationCanStart(options, op);
    const reference = this.parseLocator(locator, op);
    let manifest: TenantArtifactManifest;
    if (reference.manifestKey !== undefined) {
      const manifestObject = await this.options.backend.getObject(reference.manifestKey, reference.manifestVersionId);
      if (manifestObject === undefined) throw transportError("ARTIFACT_NOT_FOUND", op, "immutable artifact manifest is missing");
      const manifestBytes = await collectBody(manifestObject.body);
      try {
        manifest = tenantArtifactManifestCodec.deserialize(parseJsonWithDuplicateDetection(new TextDecoder().decode(manifestBytes)) as unknown);
      } catch (error) {
        throw transportError("ARTIFACT_CORRUPT", op, error instanceof Error ? error.message : "artifact manifest is not valid canonical metadata");
      }
    } else {
      const headerObject = await this.options.backend.getObject(reference.artifactKey, reference.artifactVersionId);
      if (headerObject === undefined) throw transportError("ARTIFACT_NOT_FOUND", op, "artifact object is missing");
      const header = await readEmbeddedTdba1Header(headerObject.body);
      const measuredObject = await this.options.backend.getObject(reference.artifactKey, reference.artifactVersionId);
      if (measuredObject === undefined) throw transportError("ARTIFACT_NOT_FOUND", op, "artifact object disappeared during verification");
      const measured = await hashStream(measuredObject.body);
      manifest = { ...header, storedByteLength: measured.byteLength, storedSha256: measured.sha256 } as TenantArtifactManifest;
    }
    if (manifest.artifactId !== reference.artifactId) throw transportError("ARTIFACT_CORRUPT", op, "artifact manifest does not match the object identity");
    const artifactObject = await this.options.backend.getObject(reference.artifactKey, reference.artifactVersionId);
    if (artifactObject === undefined) throw transportError("ARTIFACT_NOT_FOUND", op, "artifact object is missing");
    return { manifest, stream: artifactObject.body };
  }

  async verifyArtifact(locator: ArtifactLocator, expectedManifest: TenantArtifactManifest, options?: CallOptions): Promise<ArtifactVerificationResult> {
    const op = "ObjectStorageArtifactTransport.verifyArtifact";
    assertOperationCanStart(options, op);
    const reference = this.parseLocator(locator, op);
    const object = await this.options.backend.getObject(reference.artifactKey, reference.artifactVersionId);
    if (object === undefined) return { valid: false, failureCode: "ARTIFACT_NOT_FOUND" };
    const measured = await hashStream(object.body);
    const valid = measured.byteLength === expectedManifest.storedByteLength && measured.sha256 === expectedManifest.storedSha256;
    return {
      valid,
      storedByteLength: measured.byteLength,
      storedSha256: measured.sha256,
      ...(valid ? {} : { failureCode: "ARTIFACT_CORRUPT" }),
      evidence: { independentTransportDigest: true, objectVersionId: object.versionId },
    };
  }

  async deleteArtifact(locator: ArtifactLocator, deletionRequest: ArtifactDeletionRequest, options?: CallOptions): Promise<ArtifactDeletionReceipt> {
    const op = "ObjectStorageArtifactTransport.deleteArtifact";
    assertOperationCanStart(options, op);
    const reference = this.parseLocator(locator, op);
    if (deletionRequest.legalHoldId !== undefined && deletionRequest.legalHoldId.length !== 0) {
      return { state: "blocked", evidence: { reason: "active-legal-hold", legalHoldId: deletionRequest.legalHoldId, ...(deletionRequest.evidence ?? {}) } };
    }
    if (await this.options.retention?.isDeletionBlocked?.(locator, deletionRequest) === true) {
      return { state: "blocked", evidence: { reason: "retention-or-erasure-policy-blocked", ...(deletionRequest.evidence ?? {}) } };
    }
    const keys = this.keys(reference.artifactId, op);
    const manifestKey = reference.manifestKey ?? keys.manifestKey;
    const artifactVersions = await this.options.backend.listObjectVersions(reference.artifactKey);
    const manifestVersions = await this.options.backend.listObjectVersions(manifestKey);
    const exactArtifact = artifactVersions.filter((version) => version.key === reference.artifactKey);
    const exactManifest = manifestVersions.filter((version) => version.key === manifestKey);
    const stagingVersions = (await this.options.backend.listObjectVersions(keys.stagingPrefix)).filter((version) => version.key.startsWith(keys.stagingPrefix));
    const incompleteUploads = await this.options.backend.listMultipartUploads(keys.stagingPrefix);
    if (exactArtifact.length === 0 && exactManifest.length === 0 && stagingVersions.length === 0) {
      let purgedOnly = 0;
      for (const upload of incompleteUploads) {
        await this.options.backend.abortMultipartUpload(upload.key, upload.uploadId);
        purgedOnly += 1;
      }
      return purgedOnly === 0
        ? { state: "not-found", evidence: { reason: deletionRequest.reason, ...(deletionRequest.evidence ?? {}) } }
        : { state: "deleted", evidence: { reason: deletionRequest.reason, incompleteMultipartPurged: purgedOnly, residualMultipartCleanupOnly: true, ...(deletionRequest.evidence ?? {}) } };
    }
    const deleted: string[] = [];
    if (deletionRequest.includeVersions === true) {
      for (const version of [...exactArtifact, ...exactManifest, ...stagingVersions]) {
        await this.options.backend.deleteObject(version.key, version.versionId);
        deleted.push(version.versionId);
      }
    } else {
      await this.options.backend.deleteObject(reference.artifactKey, reference.artifactVersionId);
      await this.options.backend.deleteObject(manifestKey, reference.manifestVersionId);
      if (reference.artifactVersionId !== undefined) deleted.push(reference.artifactVersionId);
      if (reference.manifestVersionId !== undefined) deleted.push(reference.manifestVersionId);
    }
    let incompleteMultipartPurged = 0;
    for (const upload of incompleteUploads) {
      await this.options.backend.abortMultipartUpload(upload.key, upload.uploadId);
      incompleteMultipartPurged += 1;
    }
    const remainingArtifact = (await this.options.backend.listObjectVersions(reference.artifactKey)).filter((version) => version.key === reference.artifactKey && !version.deleteMarker);
    const remainingManifest = (await this.options.backend.listObjectVersions(manifestKey)).filter((version) => version.key === manifestKey && !version.deleteMarker);
    const blocked = deletionRequest.includeVersions !== true && (remainingArtifact.length > 0 || remainingManifest.length > 0);
    return {
      state: blocked ? "blocked" : "deleted",
      deletedObjectVersions: deleted,
      ...(blocked ? { blockedReason: "non-current object versions remain; retry erasure with includeVersions" } : {}),
      evidence: {
        incompleteMultipartPurged,
        objectVersionsIncluded: deletionRequest.includeVersions === true,
        deleteMarkersIncluded: deletionRequest.includeVersions === true,
        remainingArtifactVersionCount: remainingArtifact.length,
        remainingManifestVersionCount: remainingManifest.length,
        ...(deletionRequest.evidence ?? {}),
      },
    };
  }

  /** Abort incomplete multipart state older than maxAgeMilliseconds. Returns a deterministic cleanup report. */
  async purgeIncompleteMultipartUploads(nowMilliseconds: number, maxAgeMilliseconds: number): Promise<{ readonly abortedUploadIds: readonly string[] }> {
    const aborted: string[] = [];
    for (const upload of await this.options.backend.listMultipartUploads(joinKeyPrefix(this.prefix, "staging/"))) {
      if (nowMilliseconds - upload.createdAtMs < maxAgeMilliseconds) continue;
      await this.options.backend.abortMultipartUpload(upload.key, upload.uploadId);
      aborted.push(upload.uploadId);
    }
    return { abortedUploadIds: aborted };
  }
}
