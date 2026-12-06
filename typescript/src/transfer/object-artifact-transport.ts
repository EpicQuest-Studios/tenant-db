import { createHash } from "node:crypto";
import type { CallOptions } from "../core/call-options.js";
import { assertOperationCanStart } from "../core/call-options.js";
import { canonicalJson, parseJsonWithDuplicateDetection, type JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import { tenantArtifactManifestCodec, type ArtifactLocator, type TenantArtifactManifest } from "../core/records.js";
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
  return `artifacts/${artifactId}/envelope.tdba`;
}

function manifestKey(artifactId: string): string {
  return `artifacts/${artifactId}/manifest.json`;
}

async function* emptyIfUndefined(object: ObjectStoreObject | undefined): AsyncIterable<Uint8Array> {
  if (object !== undefined) yield* object.body;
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

export interface ObjectStorageArtifactTransportOptions {
  readonly backend: ObjectStoreBackend;
  readonly bucket: string;
  readonly keyPrefix?: string;
  readonly multipartPartSizeBytes?: number;
  readonly retention?: ArtifactRetentionPolicy;
}

interface ObjectArtifactReference {
  readonly artifactId: string;
  readonly artifactKey: string;
  readonly manifestKey: string;
  readonly artifactVersionId?: string | undefined;
  readonly manifestVersionId?: string | undefined;
}

/**
 * Object-storage TransferTransport with multipart staging, immutable create-only
 * publication, independent byte verification, version/delete-marker erasure, and
 * incomplete multipart cleanup. It is dependency-free; S3-compatible services are
 * integrated through the injected ObjectStoreBackend boundary.
 */
export class ObjectStorageArtifactTransport implements TransferTransport {
  private readonly prefix: string;
  private readonly partSize: number;

  constructor(private readonly options: ObjectStorageArtifactTransportOptions) {
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$/.test(options.bucket)) throw new TypeError("object artifact bucket must be a safe DNS-like name");
    this.prefix = (options.keyPrefix ?? "tenant-db").replace(/^\/+|\/+$/g, "");
    if (this.prefix.length === 0 || this.prefix.includes("..") || this.prefix.includes("\\")) throw new TypeError("object artifact key prefix must be a safe relative prefix");
    this.partSize = options.multipartPartSizeBytes ?? 8 * 1024 * 1024;
    if (!Number.isSafeInteger(this.partSize) || this.partSize < 5 * 1024 * 1024) throw new TypeError("multipart part size must be at least 5 MiB");
  }

  private keys(artifactId: string, op: string): { artifactKey: string; manifestKey: string } {
    const id = validArtifactId(artifactId, op);
    return { artifactKey: `${this.prefix}/${artifactKey(id)}`, manifestKey: `${this.prefix}/${manifestKey(id)}` };
  }

  private parseLocator(locator: ArtifactLocator, op: string): ObjectArtifactReference {
    if (locator.kind !== "object-storage") throw transportError("ARTIFACT_NOT_FOUND", op, "artifact locator kind is not object-storage");
    const artifactKeyValue = locator.metadata?.artifactKey;
    const manifestKeyValue = locator.metadata?.manifestKey;
    const artifactId = locator.metadata?.artifactId;
    if (typeof artifactKeyValue !== "string" || typeof manifestKeyValue !== "string" || typeof artifactId !== "string") {
      throw transportError("ARTIFACT_NOT_FOUND", op, "object-storage artifact locator lacks safe key metadata");
    }
    validArtifactId(artifactId, op);
    const expected = this.keys(artifactId, op);
    if (artifactKeyValue !== expected.artifactKey || manifestKeyValue !== expected.manifestKey || artifactKeyValue.includes("..") || manifestKeyValue.includes("..")) {
      throw transportError("ARTIFACT_ACCESS_DENIED", op, "object-storage artifact locator keys do not match the configured safe artifact namespace");
    }
    return {
      artifactId,
      artifactKey: artifactKeyValue,
      manifestKey: manifestKeyValue,
      artifactVersionId: typeof locator.metadata?.artifactVersionId === "string" ? locator.metadata.artifactVersionId : undefined,
      manifestVersionId: typeof locator.metadata?.manifestVersionId === "string" ? locator.metadata.manifestVersionId : undefined,
    };
  }

  private locatorFor(artifactId: string, artifact: ObjectStorePutResult, manifest: ObjectStorePutResult, expected: TenantArtifactManifest): ArtifactLocator {
    return {
      kind: "object-storage",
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

  async putArtifact(manifest: TenantArtifactManifest, stream: AsyncIterable<Uint8Array>, options?: CallOptions): Promise<ArtifactLocator> {
    const op = "ObjectStorageArtifactTransport.putArtifact";
    assertOperationCanStart(options, op);
    const validated = tenantArtifactManifestCodec.deserialize(tenantArtifactManifestCodec.serialize(manifest));
    const keys = this.keys(validated.artifactId, op);
    const upload = await this.options.backend.createMultipartUpload(keys.artifactKey, {
      ifNoneMatch: "*",
      metadata: { artifactId: validated.artifactId, publication: "multipart-staging" },
    });
    const hash = createHash("sha256");
    let byteLength = 0n;
    const parts: ObjectStoreMultipartPart[] = [];
    let publishedArtifact: ObjectStorePutResult | undefined;
    let manifestPublished = false;
    let partNumber = 0;
    let pending = new Uint8Array(0);
    const flushPart = async (final: boolean): Promise<void> => {
      if (pending.length === 0 || (!final && pending.length < this.partSize)) return;
      const piece = pending;
      pending = new Uint8Array(0);
      partNumber += 1;
      parts.push(await this.options.backend.uploadPart(keys.artifactKey, upload.uploadId, partNumber, piece));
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
      if (parts.length === 0) {
        throw transportError("ARTIFACT_CORRUPT", op, "empty artifacts cannot be published");
      }
      const published = await this.options.backend.completeMultipartUpload(keys.artifactKey, upload.uploadId, parts);
      publishedArtifact = published;
      const reread = await this.options.backend.getObject(keys.artifactKey, published.versionId);
      if (reread === undefined) throw transportError("ARTIFACT_CORRUPT", op, "published object is not independently readable");
      const measured = await hashStream(reread.body);
      if (measured.byteLength !== validated.storedByteLength || measured.sha256 !== validated.storedSha256) {
        throw transportError("ARTIFACT_CORRUPT", op, "published object failed independent byte verification");
      }
      const manifestBytes = new TextEncoder().encode(canonicalJson(tenantArtifactManifestCodec.serialize(validated)));
      const manifestPublication = await this.options.backend.putObject({
        key: keys.manifestKey,
        body: manifestBytes,
        contentType: "application/json",
        ifNoneMatch: "*",
        metadata: { artifactId: validated.artifactId, publication: "manifest" },
      });
      manifestPublished = true;
      return this.locatorFor(validated.artifactId, published, manifestPublication, validated);
    } catch (error) {
      await this.options.backend.abortMultipartUpload(keys.artifactKey, upload.uploadId).catch(() => undefined);
      if (!manifestPublished && publishedArtifact !== undefined) {
        await this.options.backend.deleteObject(publishedArtifact.key, publishedArtifact.versionId).catch(() => undefined);
      }
      if (error instanceof ObjectStoreBackendConflictError) {
        throw transportError("TRANSFER_FAILED", op, error.message);
      }
      throw error;
    }
  }

  async getArtifact(locator: ArtifactLocator, options?: CallOptions): Promise<ArtifactWithStream> {
    const op = "ObjectStorageArtifactTransport.getArtifact";
    assertOperationCanStart(options, op);
    const reference = this.parseLocator(locator, op);
    if (reference.artifactVersionId === undefined || reference.manifestVersionId === undefined) {
      throw transportError("ARTIFACT_ACCESS_DENIED", op, "immutable object artifact retrieval requires pinned artifact and manifest version identifiers");
    }
    const manifestObject = await this.options.backend.getObject(reference.manifestKey, reference.manifestVersionId);
    const artifactObject = await this.options.backend.getObject(reference.artifactKey, reference.artifactVersionId);
    if (manifestObject === undefined || artifactObject === undefined) {
      throw transportError("ARTIFACT_NOT_FOUND", op, "artifact object or immutable manifest is missing");
    }
    const manifestBytes = await collectBody(manifestObject.body);
    let manifest: TenantArtifactManifest;
    try {
      manifest = tenantArtifactManifestCodec.deserialize(parseJsonWithDuplicateDetection(new TextDecoder().decode(manifestBytes)) as unknown);
    } catch (error) {
      throw transportError("ARTIFACT_CORRUPT", op, error instanceof Error ? error.message : "artifact manifest is not valid canonical metadata");
    }
    if (manifest.artifactId !== reference.artifactId) throw transportError("ARTIFACT_CORRUPT", op, "artifact manifest does not match the object identity");
    return { manifest, stream: emptyIfUndefined(artifactObject) };
  }

  async verifyArtifact(locator: ArtifactLocator, expectedManifest: TenantArtifactManifest, options?: CallOptions): Promise<ArtifactVerificationResult> {
    const op = "ObjectStorageArtifactTransport.verifyArtifact";
    assertOperationCanStart(options, op);
    const reference = this.parseLocator(locator, op);
    if (reference.artifactVersionId === undefined || reference.manifestVersionId === undefined) {
      throw transportError("ARTIFACT_ACCESS_DENIED", op, "immutable object artifact verification requires pinned artifact and manifest version identifiers");
    }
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
    const artifactVersions = await this.options.backend.listObjectVersions(reference.artifactKey);
    const manifestVersions = await this.options.backend.listObjectVersions(reference.manifestKey);
    const exactArtifact = artifactVersions.filter((version) => version.key === reference.artifactKey);
    const exactManifest = manifestVersions.filter((version) => version.key === reference.manifestKey);
    const incompleteUploads = await this.options.backend.listMultipartUploads(`${this.prefix}/artifacts/${reference.artifactId}/`);
    if (exactArtifact.length === 0 && exactManifest.length === 0) {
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
      for (const version of [...exactArtifact, ...exactManifest]) {
        await this.options.backend.deleteObject(version.key, version.versionId);
        deleted.push(version.versionId);
      }
    } else {
      await this.options.backend.deleteObject(reference.artifactKey, reference.artifactVersionId);
      await this.options.backend.deleteObject(reference.manifestKey, reference.manifestVersionId);
      if (reference.artifactVersionId !== undefined) deleted.push(reference.artifactVersionId);
      if (reference.manifestVersionId !== undefined) deleted.push(reference.manifestVersionId);
    }
    let incompleteMultipartPurged = 0;
    for (const upload of incompleteUploads) {
      await this.options.backend.abortMultipartUpload(upload.key, upload.uploadId);
      incompleteMultipartPurged += 1;
    }
    const remainingArtifact = (await this.options.backend.listObjectVersions(reference.artifactKey)).filter((version) => version.key === reference.artifactKey && !version.deleteMarker);
    const remainingManifest = (await this.options.backend.listObjectVersions(reference.manifestKey)).filter((version) => version.key === reference.manifestKey && !version.deleteMarker);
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
    for (const upload of await this.options.backend.listMultipartUploads(`${this.prefix}/artifacts/`)) {
      if (nowMilliseconds - upload.createdAtMs < maxAgeMilliseconds) continue;
      await this.options.backend.abortMultipartUpload(upload.key, upload.uploadId);
      aborted.push(upload.uploadId);
    }
    return { abortedUploadIds: aborted };
  }
}
