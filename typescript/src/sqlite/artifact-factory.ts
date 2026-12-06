import path from "node:path";
import { bytesToBase64Url, base64UrlToBytes } from "../core/bytes.js";
import { TenantDbError } from "../core/errors.js";
import { createUuidV7, parseUuidV7, type DatabaseId, type InstanceId, type TenantKey } from "../core/ids.js";
import type { ArtifactCompression, ArtifactCoverage, ArtifactKind, ArtifactPurpose, ArtifactRecord, ArtifactLocator, IsolationMode, TenantArtifactManifest, TenantArtifactManifestHeader, TableArtifactEntry } from "../core/records.js";
import type { KeyProvider, TransferTransport } from "../core/ports.js";
import { createTdba1EncryptionMaterial, decodeTdba1EnvelopeStreamToStaging, encodeTdba1EnvelopeStream, tdba1ManifestSha256, type Tdba1EncryptionMaterial } from "../core/tdba1.js";
import { epochMillisecondsToTimestamp, parseUtcTimestamp, type UtcTimestamp } from "../core/timestamps.js";
import { FileTdba1StagingSink, hashFile, readFileByteStream, writeByteStreamToFile } from "./artifact-files.js";

export interface ProducedArtifact {
  readonly artifactId: string;
  readonly header: TenantArtifactManifestHeader;
  readonly manifest: TenantArtifactManifest;
  readonly locator: ArtifactLocator;
}

export interface ArtifactProductionRequest {
  readonly artifactId?: string;
  readonly purpose: ArtifactPurpose;
  readonly artifactKind: ArtifactKind;
  readonly isolation: IsolationMode;
  readonly tenantKey?: TenantKey | undefined;
  readonly databaseId?: DatabaseId | undefined;
  readonly shardId?: number | undefined;
  readonly sourceInstanceId?: InstanceId | undefined;
  readonly sourceOwnerEpoch?: bigint | undefined;
  readonly movementId?: string | undefined;
  readonly writeFenceId?: string | undefined;
  readonly writeFenceSequence?: bigint | undefined;
  readonly coverage: ArtifactCoverage;
  readonly schemaUnitId?: string | undefined;
  readonly targetSchemaVersion?: bigint | undefined;
  readonly appliedSchemaVersion?: bigint | undefined;
  readonly schemaFingerprint?: string | undefined;
  readonly tableManifest?: readonly TableArtifactEntry[] | undefined;
  readonly payloadMediaType: string;
  readonly compression: ArtifactCompression;
  readonly encryptionKeyId?: string | undefined;
  readonly payloadPath: string;
  readonly plaintextSha256?: string | undefined;
}

export interface ArtifactFactoryOptions {
  readonly storageRoot: string;
  readonly transport: TransferTransport;
  readonly keyProvider?: KeyProvider;
}

function now(): UtcTimestamp { return epochMillisecondsToTimestamp(Date.now()); }

function artifactError(code: "ARTIFACT_ACCESS_DENIED" | "ARTIFACT_CORRUPT" | "ARTIFACT_FORMAT_UNSUPPORTED", op: string, message: string): TenantDbError {
  return new TenantDbError(code, { op, backend: "sqlite", retryable: false, message });
}

export class SqliteArtifactFactory {
  constructor(private readonly options: ArtifactFactoryOptions) {}

  async produce(request: ArtifactProductionRequest): Promise<ProducedArtifact> {
    const op = "sqlite.artifactFactory.produce";
    const artifactId = parseUuidV7(request.artifactId ?? createUuidV7(), "artifactId");
    const measured = await hashFile(request.payloadPath);
    const plaintextSha256 = request.plaintextSha256 ?? measured.sha256;
    let encryption: TenantArtifactManifestHeader["encryption"];
    let material: Tdba1EncryptionMaterial | undefined;
    if (request.encryptionKeyId !== undefined) {
      if (this.options.keyProvider === undefined) throw artifactError("ARTIFACT_ACCESS_DENIED", op, "artifact encryption was requested without a key provider");
      material = createTdba1EncryptionMaterial();
      const wrapped = await this.options.keyProvider.wrapDataKey(request.encryptionKeyId, material.dataKey);
      encryption = {
        algorithm: "AES-256-GCM",
        keyId: request.encryptionKeyId,
        wrappedDataKey: bytesToBase64Url(wrapped),
        nonce: bytesToBase64Url(material.nonce),
        aadProfile: "tdba1-v1",
      };
    }
    const header = {
      formatVersion: 1,
      envelope: "tdba1",
      artifactId,
      purpose: request.purpose,
      artifactKind: request.artifactKind,
      engine: "sqlite",
      isolation: request.isolation,
      ...(request.tenantKey === undefined ? {} : { tenantKey: request.tenantKey }),
      ...(request.databaseId === undefined ? {} : { databaseId: request.databaseId }),
      ...(request.shardId === undefined ? {} : { shardId: request.shardId }),
      ...(request.sourceInstanceId === undefined ? {} : { sourceInstanceId: request.sourceInstanceId }),
      ...(request.sourceOwnerEpoch === undefined ? {} : { sourceOwnerEpoch: request.sourceOwnerEpoch }),
      ...(request.movementId === undefined ? {} : { movementId: request.movementId }),
      ...(request.writeFenceId === undefined ? {} : { writeFenceId: request.writeFenceId }),
      ...(request.writeFenceSequence === undefined ? {} : { writeFenceSequence: request.writeFenceSequence }),
      coverage: request.coverage,
      ...(request.schemaUnitId === undefined ? {} : { schemaUnitId: request.schemaUnitId }),
      ...(request.targetSchemaVersion === undefined ? {} : { targetSchemaVersion: request.targetSchemaVersion }),
      ...(request.appliedSchemaVersion === undefined ? {} : { appliedSchemaVersion: request.appliedSchemaVersion }),
      ...(request.schemaFingerprint === undefined ? {} : { schemaFingerprint: request.schemaFingerprint }),
      sqliteApplicationId: 0x544e4442,
      tenantDbMetadataVersion: 1n,
      ...(request.tableManifest === undefined ? {} : { tableManifest: request.tableManifest }),
      payloadMediaType: request.payloadMediaType,
      compression: request.compression,
      ...(encryption === undefined ? {} : { encryption }),
      payloadByteLength: measured.byteLength,
      ...(encryption === undefined ? { payloadSha256: plaintextSha256 } : {}),
      createdAt: now(),
    } as TenantArtifactManifestHeader;
    const spoolPath = path.join(this.options.storageRoot, "artifacts", "staging", `${artifactId}.tdba`);
    let stored: { byteLength: bigint; sha256: string };
    try {
      stored = await writeByteStreamToFile(encodeTdba1EnvelopeStream(header, readFileByteStream(request.payloadPath), material === undefined ? {} : { encryptionMaterial: material }), spoolPath);
      const manifest = { ...header, storedByteLength: stored.byteLength, storedSha256: stored.sha256 } as TenantArtifactManifest;
      const locator = await this.options.transport.putArtifact(manifest, readFileByteStream(spoolPath));
      const verification = await this.options.transport.verifyArtifact(locator, manifest);
      if (!verification.valid) throw artifactError("ARTIFACT_CORRUPT", op, "published artifact failed independent transport verification");
      return { artifactId, header, manifest, locator };
    } finally {
      try { await import("node:fs/promises").then(({ rm }) => rm(spoolPath, { force: true })); } catch { }
    }
  }

  async decodeToFile(record: ArtifactRecord, destinationPath: string): Promise<{ header: TenantArtifactManifestHeader; plaintextSha256?: string; plaintextByteLength: bigint }> {
    const op = "sqlite.artifactFactory.decodeToFile";
    const artifact = await this.options.transport.getArtifact(record.locator);
    if (artifact.manifest.artifactId !== record.artifactId) throw artifactError("ARTIFACT_CORRUPT", op, "artifact identity does not match catalog record");
    const { storedByteLength: _storedByteLength, storedSha256: _storedSha256, ...headerProjection } = artifact.manifest;
    if (tdba1ManifestSha256(headerProjection) !== record.manifestSha256) throw artifactError("ARTIFACT_CORRUPT", op, "artifact manifest digest does not match catalog record");
    const verification = await this.options.transport.verifyArtifact(record.locator, artifact.manifest);
    if (!verification.valid) throw artifactError("ARTIFACT_CORRUPT", op, "artifact transport digest validation failed");
    let material: Tdba1EncryptionMaterial | undefined;
    if (artifact.manifest.encryption !== undefined) {
      if (this.options.keyProvider === undefined) throw artifactError("ARTIFACT_ACCESS_DENIED", op, "encrypted artifact requires a key provider");
      const dataKey = await this.options.keyProvider.unwrapDataKey(artifact.manifest.encryption.keyId, base64UrlToBytes(artifact.manifest.encryption.wrappedDataKey));
      material = { dataKey, nonce: base64UrlToBytes(artifact.manifest.encryption.nonce) };
    }
    const sink = new FileTdba1StagingSink(destinationPath);
    try {
      const metadata = await decodeTdba1EnvelopeStreamToStaging(artifact.stream, sink, material === undefined ? {} : { encryptionMaterial: material });
      await sink.commit();
      return { header: metadata.header, plaintextByteLength: metadata.plaintextByteLength, ...(metadata.plaintextSha256 === undefined ? { plaintextSha256: sink.sha256 } : { plaintextSha256: metadata.plaintextSha256 }) };
    } catch (error) {
      await sink.abort(error);
      throw error;
    }
  }
}

export function artifactRetainUntil(createdAt: UtcTimestamp, retentionNanoseconds: bigint): UtcTimestamp {
  return parseUtcTimestamp(new Date(Date.parse(createdAt) + Number(retentionNanoseconds / 1000000n)).toISOString());
}
