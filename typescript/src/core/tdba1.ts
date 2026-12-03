import { createCipheriv, createDecipheriv, createHash, randomBytes } from "node:crypto";
import { createZstdCompress, createZstdDecompress, zstdCompressSync, zstdDecompressSync } from "node:zlib";
import { Readable } from "node:stream";
import { base64UrlToBytes, bytesEqual, bytesToHex, concatBytes } from "./bytes.js";
import { canonicalJson, canonicalJsonBytes, parseCanonicalJsonBytes, type JsonObject } from "./canonical-json.js";
import { TenantDbError } from "./errors.js";
import {
  tenantArtifactManifestHeaderCodec,
  type ArtifactEncryption,
  type TenantArtifactManifestHeader,
} from "./records.js";

export const TDBA1_MAGIC = "TDBA1\n";
export const TDBA1_MAGIC_BYTES = new TextEncoder().encode(TDBA1_MAGIC);
export const TDBA1_PREFIX_LENGTH = TDBA1_MAGIC_BYTES.length + 4;
export const TDBA1_GCM_TAG_LENGTH = 16;
export const TDBA1_AES256_KEY_LENGTH = 32;
export const TDBA1_GCM_NONCE_LENGTH = 12;
export const TDBA1_MAX_ENCRYPTED_PAYLOAD_BYTES = 34359738368n;
export const TDBA1_MAX_HEADER_BYTES = 16 * 1024 * 1024;

export interface Tdba1EncryptionMaterial {
  /** Raw 256-bit AES-GCM data key. Callers must protect it and never log it. */
  readonly dataKey: Uint8Array;
  /** The exact 96-bit nonce whose base64url form is present in the manifest header. */
  readonly nonce: Uint8Array;
}

export interface Tdba1CodecOptions {
  readonly encryptionMaterial?: Tdba1EncryptionMaterial;
  /**
   * Internal conformance-test seam for lowering the encrypted-payload cap.
   * It may only lower the normative 32 GiB cap and is never a policy override
   * for production artifact writers.
   */
  readonly maxEncryptedPayloadBytes?: bigint;
}

export interface EncodedTdba1Envelope {
  readonly bytes: Uint8Array;
  readonly headerCanonicalJson: string;
  readonly headerByteLength: number;
  readonly storedByteLength: bigint;
  readonly storedSha256: string;
}

export interface DecodedTdba1Envelope {
  readonly header: TenantArtifactManifestHeader;
  readonly payload: Uint8Array;
  readonly headerCanonicalJson: string;
  readonly headerByteLength: number;
  readonly storedByteLength: bigint;
  readonly storedSha256: string;
}

function artifactError(code: "ARTIFACT_CORRUPT" | "ARTIFACT_FORMAT_UNSUPPORTED" | "ARTIFACT_ACCESS_DENIED", op: string, message: string): TenantDbError {
  return new TenantDbError(code, {
    op,
    backend: "transport",
    retryable: false,
    message,
  });
}

function encryptedPayloadCap(options: Tdba1CodecOptions, op: string): bigint {
  const cap = options.maxEncryptedPayloadBytes ?? TDBA1_MAX_ENCRYPTED_PAYLOAD_BYTES;
  if (typeof cap !== "bigint" || cap < BigInt(TDBA1_GCM_TAG_LENGTH) || cap > TDBA1_MAX_ENCRYPTED_PAYLOAD_BYTES) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", op, "maxEncryptedPayloadBytes test seam must be a bigint in [16,32 GiB]");
  }
  return cap;
}

function assertEncryptedPayloadWithinCap(ciphertextByteLength: bigint, cap: bigint, op: string): void {
  if (ciphertextByteLength + BigInt(TDBA1_GCM_TAG_LENGTH) > cap) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", op, "ciphertext plus 16-byte GCM tag exceeds the 32 GiB tdba1 v1 limit");
  }
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function validateBase64UrlNoPadding(value: unknown, field: string): Uint8Array {
  if (typeof value !== "string" || !/^[A-Za-z0-9_-]*$/.test(value) || value.includes("=") || value.length % 4 === 1) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateEncryption", `${field} must be canonical base64url without padding`);
  }
  return base64UrlToBytes(value);
}

export function validateArtifactEncryption(encryption: unknown): ArtifactEncryption {
  if (!isPlainObject(encryption)) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateEncryption", "encryption must be an object");
  }
  const allowed = new Set(["algorithm", "keyId", "wrappedDataKey", "nonce", "aadProfile"]);
  for (const key of Object.keys(encryption)) {
    if (!allowed.has(key)) {
      throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateEncryption", `unknown encryption field ${key}`);
    }
  }
  if (encryption.algorithm !== "AES-256-GCM") {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateEncryption", "only AES-256-GCM is supported in tdba1 v1");
  }
  if (encryption.aadProfile !== "tdba1-v1") {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateEncryption", "aadProfile must be tdba1-v1");
  }
  if (typeof encryption.keyId !== "string" || encryption.keyId.length === 0) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateEncryption", "keyId must be non-empty");
  }
  const wrappedDataKey = validateBase64UrlNoPadding(encryption.wrappedDataKey, "wrappedDataKey");
  if (wrappedDataKey.length === 0) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateEncryption", "wrappedDataKey must not decode to zero bytes");
  }
  const nonce = validateBase64UrlNoPadding(encryption.nonce, "nonce");
  if (nonce.length !== TDBA1_GCM_NONCE_LENGTH) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateEncryption", "nonce must decode to exactly 12 bytes");
  }
  return encryption as unknown as ArtifactEncryption;
}

export function validateTdba1Header(header: TenantArtifactManifestHeader): TenantArtifactManifestHeader {
  if (header.formatVersion !== 1 || header.envelope !== "tdba1") {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateHeader", "unsupported artifact envelope format");
  }
  if (header.payloadByteLength < 0n) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateHeader", "payloadByteLength must not be negative");
  }
  if (header.encryption !== undefined) {
    validateArtifactEncryption(header.encryption);
    if (header.payloadSha256 !== undefined) {
      throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateHeader", "encrypted artifact headers must omit payloadSha256");
    }
  } else if (header.payloadSha256 === undefined) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateHeader", "unencrypted artifact headers must include payloadSha256");
  }
  if (header.compression !== "none" && header.compression !== "zstd") {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateHeader", "compression must be none or zstd");
  }
  return header;
}


function tableManifestForWire(value: unknown): unknown {
  if (!Array.isArray(value)) return value;
  return value.map((entry) => {
    if (typeof entry !== "object" || entry === null || Array.isArray(entry)) return entry;
    const copy: Record<string, unknown> = { ...(entry as Record<string, unknown>) };
    if (typeof copy.rowCount === "bigint") copy.rowCount = copy.rowCount.toString();
    if (typeof copy.byteLength === "bigint") copy.byteLength = copy.byteLength.toString();
    return copy;
  });
}

function tableManifestFromWire(value: unknown): unknown {
  if (!Array.isArray(value)) return value;
  return value.map((entry) => {
    if (typeof entry !== "object" || entry === null || Array.isArray(entry)) return entry;
    const copy: Record<string, unknown> = { ...(entry as Record<string, unknown>) };
    if (typeof copy.rowCount === "string" || typeof copy.rowCount === "number") copy.rowCount = BigInt(copy.rowCount);
    if (typeof copy.byteLength === "string" || typeof copy.byteLength === "number") copy.byteLength = BigInt(copy.byteLength);
    return copy;
  });
}

export function deserializeTdba1Header(document: unknown): TenantArtifactManifestHeader {
  try {
    const parsed = tenantArtifactManifestHeaderCodec.deserialize(document) as unknown as Record<string, unknown>;
    if (parsed.tableManifest !== undefined) parsed.tableManifest = tableManifestFromWire(parsed.tableManifest) as never;
    return validateTdba1Header(parsed as unknown as TenantArtifactManifestHeader);
  } catch (error) {
    if (error instanceof TenantDbError) {
      throw error;
    }
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.deserializeHeader", error instanceof Error ? error.message : "invalid artifact header");
  }
}

export function canonicalTdba1HeaderJson(header: TenantArtifactManifestHeader): string {
  validateTdba1Header(header);
  const wire = { ...(header as unknown as Record<string, unknown>) };
  if (wire.tableManifest !== undefined) wire.tableManifest = tableManifestForWire(wire.tableManifest) as never;
  return canonicalJson(tenantArtifactManifestHeaderCodec.serialize(wire as unknown as TenantArtifactManifestHeader));
}

export function createTdba1EncryptionMaterial(): Tdba1EncryptionMaterial {
  return {
    dataKey: new Uint8Array(randomBytes(TDBA1_AES256_KEY_LENGTH)),
    nonce: new Uint8Array(randomBytes(TDBA1_GCM_NONCE_LENGTH)),
  };
}

function validateEncryptionMaterial(header: TenantArtifactManifestHeader, material: Tdba1EncryptionMaterial | undefined, op: string): Tdba1EncryptionMaterial {
  if (material === undefined) {
    throw artifactError("ARTIFACT_ACCESS_DENIED", op, "artifact data key is required for AES-256-GCM decryption/encryption");
  }
  if (material.dataKey.length !== TDBA1_AES256_KEY_LENGTH) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", op, "AES-256-GCM data key must be exactly 32 bytes");
  }
  if (material.nonce.length !== TDBA1_GCM_NONCE_LENGTH) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", op, "AES-256-GCM nonce must be exactly 12 bytes");
  }
  const encryption = validateArtifactEncryption(header.encryption);
  if (!bytesEqual(base64UrlToBytes(encryption.nonce), material.nonce)) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", op, "encryption material nonce does not match manifest nonce");
  }
  return material;
}

function tdba1Prefix(headerByteLength: number): Uint8Array {
  const result = new Uint8Array(TDBA1_PREFIX_LENGTH);
  result.set(TDBA1_MAGIC_BYTES, 0);
  new DataView(result.buffer, result.byteOffset, result.byteLength).setUint32(6, headerByteLength, false);
  return result;
}

function sha256Bytes(value: Uint8Array): string {
  return createHash("sha256").update(value).digest("hex");
}

export type ZstdFrameBlockType = "raw" | "rle" | "compressed";

type ZstdScannerState = "magic" | "descriptor" | "frameHeader" | "blockHeader" | "blockContent" | "checksum" | "done";

/**
 * Incremental structural scanner for exactly one zstd data frame. It does not decode
 * entropy-coded block contents; Node's zstd decoder does that after/while this scanner
 * proves frame completeness, block layout, and absence of trailing bytes.
 */
class StrictZstdFrameScanner {
  private state: ZstdScannerState = "magic";
  private readonly smallBuffer = new Uint8Array(18);
  private smallLength = 0;
  private smallNeeded = 4;
  private remainingBlockContent = 0;
  private lastBlock = false;
  private contentChecksum = false;
  readonly blockTypes: ZstdFrameBlockType[] = [];

  feed(chunk: Uint8Array): void {
    let offset = 0;
    while (offset < chunk.length) {
      if (this.state === "done") {
        throw artifactError("ARTIFACT_CORRUPT", "tdba1.zstd", "zstd payload has trailing bytes after its single data frame");
      }
      if (this.state === "blockContent") {
        const count = Math.min(this.remainingBlockContent, chunk.length - offset);
        this.remainingBlockContent -= count;
        offset += count;
        if (this.remainingBlockContent === 0) {
          this.finishBlock();
        }
        continue;
      }

      const count = Math.min(this.smallNeeded - this.smallLength, chunk.length - offset);
      this.smallBuffer.set(chunk.slice(offset, offset + count), this.smallLength);
      this.smallLength += count;
      offset += count;
      if (this.smallLength === this.smallNeeded) {
        this.processSmallInput();
      }
    }
  }

  finish(): void {
    if (this.state !== "done") {
      throw artifactError("ARTIFACT_CORRUPT", "tdba1.zstd", "zstd payload is truncated before the end of its single data frame");
    }
  }

  private resetSmallInput(state: ZstdScannerState, needed: number): void {
    this.state = state;
    this.smallLength = 0;
    this.smallNeeded = needed;
  }

  private processSmallInput(): void {
    switch (this.state) {
      case "magic": {
        if (this.smallBuffer[0] !== 0x28 || this.smallBuffer[1] !== 0xb5 || this.smallBuffer[2] !== 0x2f || this.smallBuffer[3] !== 0xfd) {
          throw artifactError("ARTIFACT_CORRUPT", "tdba1.zstd", "zstd payload does not start with the zstd data-frame magic number");
        }
        this.resetSmallInput("descriptor", 1);
        return;
      }
      case "descriptor": {
        const descriptor = this.smallBuffer[0] ?? 0;
        if ((descriptor & 0x08) !== 0) {
          throw artifactError("ARTIFACT_CORRUPT", "tdba1.zstd", "zstd frame header reserved bit is nonzero");
        }
        const frameContentSizeFlag = descriptor >>> 6;
        const singleSegment = (descriptor & 0x20) !== 0;
        this.contentChecksum = (descriptor & 0x04) !== 0;
        const dictionaryIdFlag = descriptor & 0x03;
        const dictionaryIdLength = dictionaryIdFlag === 0 ? 0 : dictionaryIdFlag === 1 ? 1 : dictionaryIdFlag === 2 ? 2 : 4;
        const frameContentSizeLength = frameContentSizeFlag === 0
          ? (singleSegment ? 1 : 0)
          : frameContentSizeFlag === 1
            ? 2
            : frameContentSizeFlag === 2
              ? 4
              : 8;
        const windowDescriptorLength = singleSegment ? 0 : 1;
        const remainingHeaderLength = windowDescriptorLength + dictionaryIdLength + frameContentSizeLength;
        if (remainingHeaderLength === 0) {
          this.resetSmallInput("blockHeader", 3);
        } else {
          this.resetSmallInput("frameHeader", remainingHeaderLength);
        }
        return;
      }
      case "frameHeader":
        this.resetSmallInput("blockHeader", 3);
        return;
      case "blockHeader": {
        const blockHeader = (this.smallBuffer[0] ?? 0) | ((this.smallBuffer[1] ?? 0) << 8) | ((this.smallBuffer[2] ?? 0) << 16);
        this.lastBlock = (blockHeader & 1) !== 0;
        const blockType = (blockHeader >>> 1) & 0x03;
        const blockSize = blockHeader >>> 3;
        if (blockType === 3) {
          throw artifactError("ARTIFACT_CORRUPT", "tdba1.zstd", "zstd block type is reserved");
        }
        this.blockTypes.push(blockType === 0 ? "raw" : blockType === 1 ? "rle" : "compressed");
        this.remainingBlockContent = blockType === 1 ? 1 : blockSize;
        this.smallLength = 0;
        this.smallNeeded = 3;
        if (this.remainingBlockContent === 0) {
          this.finishBlock();
        } else {
          this.state = "blockContent";
        }
        return;
      }
      case "checksum":
        this.state = "done";
        return;
      default:
        throw new TypeError("invalid strict zstd scanner state");
    }
  }

  private finishBlock(): void {
    if (!this.lastBlock) {
      this.resetSmallInput("blockHeader", 3);
      return;
    }
    if (this.contentChecksum) {
      this.resetSmallInput("checksum", 4);
    } else {
      this.state = "done";
    }
  }
}

export function inspectZstdFrameBlockTypes(frame: Uint8Array): readonly ZstdFrameBlockType[] {
  const scanner = new StrictZstdFrameScanner();
  scanner.feed(frame);
  scanner.finish();
  return scanner.blockTypes;
}

function validateSingleZstdFrame(frame: Uint8Array): void {
  inspectZstdFrameBlockTypes(frame);
}

async function* strictZstdFrameChunks(input: AsyncIterable<Uint8Array>): AsyncIterable<Uint8Array> {
  const scanner = new StrictZstdFrameScanner();
  for await (const chunk of input) {
    scanner.feed(chunk);
    yield chunk;
  }
  scanner.finish();
}

export function encodeTdba1Envelope(
  header: TenantArtifactManifestHeader,
  payload: Uint8Array,
  options: Tdba1CodecOptions = {},
): EncodedTdba1Envelope {
  validateTdba1Header(header);
  if (BigInt(payload.length) !== header.payloadByteLength) {
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.encode", "payload byte length does not match manifest payloadByteLength");
  }
  if (header.encryption === undefined && sha256Bytes(payload) !== header.payloadSha256) {
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.encode", "payload SHA-256 does not match manifest payloadSha256");
  }

  const headerCanonicalJson = canonicalTdba1HeaderJson(header);
  const headerBytes = new TextEncoder().encode(headerCanonicalJson);
  if (headerBytes.length > TDBA1_MAX_HEADER_BYTES) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.encode", "canonical artifact header exceeds the 16 MiB tdba1 v1 limit");
  }
  const prefix = tdba1Prefix(headerBytes.length);
  const aad = concatBytes(prefix, headerBytes);

  let processedPayload: Uint8Array;
  if (header.compression === "zstd") {
    processedPayload = new Uint8Array(zstdCompressSync(payload));
    validateSingleZstdFrame(processedPayload);
  } else {
    processedPayload = new Uint8Array(payload);
  }

  let storedPayload: Uint8Array;
  if (header.encryption === undefined) {
    storedPayload = processedPayload;
  } else {
    assertEncryptedPayloadWithinCap(BigInt(processedPayload.length), encryptedPayloadCap(options, "tdba1.encode"), "tdba1.encode");
    const material = validateEncryptionMaterial(header, options.encryptionMaterial, "tdba1.encode");
    const cipher = createCipheriv("aes-256-gcm", material.dataKey, material.nonce, { authTagLength: TDBA1_GCM_TAG_LENGTH });
    cipher.setAAD(aad);
    const ciphertext = concatBytes(new Uint8Array(cipher.update(processedPayload)), new Uint8Array(cipher.final()));
    storedPayload = concatBytes(ciphertext, new Uint8Array(cipher.getAuthTag()));
  }

  const bytes = concatBytes(prefix, headerBytes, storedPayload);
  return {
    bytes,
    headerCanonicalJson,
    headerByteLength: headerBytes.length,
    storedByteLength: BigInt(bytes.length),
    storedSha256: sha256Bytes(bytes),
  };
}

export function decodeTdba1Envelope(
  envelope: Uint8Array,
  options: Tdba1CodecOptions = {},
): DecodedTdba1Envelope {
  if (envelope.length < TDBA1_PREFIX_LENGTH) {
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.decode", "artifact is truncated before the fixed envelope prefix");
  }
  if (!bytesEqual(envelope.slice(0, TDBA1_MAGIC_BYTES.length), TDBA1_MAGIC_BYTES)) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.decode", "artifact magic is not TDBA1");
  }
  const headerByteLength = new DataView(envelope.buffer, envelope.byteOffset, envelope.byteLength).getUint32(6, false);
  if (headerByteLength === 0) {
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.decode", "artifact header length is zero");
  }
  if (headerByteLength > TDBA1_MAX_HEADER_BYTES) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.decode", "canonical artifact header length exceeds the 16 MiB tdba1 v1 limit");
  }
  if (envelope.length < TDBA1_PREFIX_LENGTH + headerByteLength) {
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.decode", "artifact is truncated inside the canonical header");
  }
  const prefix = envelope.slice(0, TDBA1_PREFIX_LENGTH);
  const headerBytes = envelope.slice(TDBA1_PREFIX_LENGTH, TDBA1_PREFIX_LENGTH + headerByteLength);
  let headerDocument: unknown;
  let headerCanonicalJson: string;
  try {
    headerDocument = parseCanonicalJsonBytes(headerBytes);
    headerCanonicalJson = canonicalJson(headerDocument as JsonObject);
  } catch (error) {
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.decode", error instanceof Error ? error.message : "artifact header is not canonical JSON");
  }
  const header = deserializeTdba1Header(headerDocument);
  const storedPayload = envelope.slice(TDBA1_PREFIX_LENGTH + headerByteLength);

  let processedPayload: Uint8Array;
  if (header.encryption === undefined) {
    processedPayload = storedPayload;
  } else {
    const material = validateEncryptionMaterial(header, options.encryptionMaterial, "tdba1.decode");
    if (storedPayload.length < TDBA1_GCM_TAG_LENGTH) {
      throw artifactError("ARTIFACT_CORRUPT", "tdba1.decode", "encrypted artifact is truncated before its authentication tag");
    }
    const ciphertext = storedPayload.slice(0, storedPayload.length - TDBA1_GCM_TAG_LENGTH);
    assertEncryptedPayloadWithinCap(BigInt(ciphertext.length), encryptedPayloadCap(options, "tdba1.decode"), "tdba1.decode");
    const tag = storedPayload.slice(storedPayload.length - TDBA1_GCM_TAG_LENGTH);
    try {
      const decipher = createDecipheriv("aes-256-gcm", material.dataKey, material.nonce, { authTagLength: TDBA1_GCM_TAG_LENGTH });
      decipher.setAAD(concatBytes(prefix, headerBytes));
      decipher.setAuthTag(tag);
      processedPayload = concatBytes(new Uint8Array(decipher.update(ciphertext)), new Uint8Array(decipher.final()));
    } catch {
      throw artifactError("ARTIFACT_CORRUPT", "tdba1.decode", "AES-256-GCM authentication failed; AAD, ciphertext, or tag is corrupt");
    }
  }

  let payload: Uint8Array;
  if (header.compression === "zstd") {
    validateSingleZstdFrame(processedPayload);
    try {
      payload = new Uint8Array(zstdDecompressSync(processedPayload));
    } catch {
      throw artifactError("ARTIFACT_CORRUPT", "tdba1.decode", "zstd payload decompression failed");
    }
  } else {
    payload = processedPayload;
  }

  if (BigInt(payload.length) !== header.payloadByteLength) {
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.decode", "decoded payload byte length does not match manifest payloadByteLength");
  }
  if (header.encryption === undefined && sha256Bytes(payload) !== header.payloadSha256) {
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.decode", "decoded payload SHA-256 does not match manifest payloadSha256");
  }

  return {
    header,
    payload,
    headerCanonicalJson,
    headerByteLength,
    storedByteLength: BigInt(envelope.length),
    storedSha256: sha256Bytes(envelope),
  };
}

export function tdba1ManifestSha256(header: TenantArtifactManifestHeader): string {
  return createHash("sha256").update(canonicalJsonBytes(tenantArtifactManifestHeaderCodec.serialize(validateTdba1Header(header)))).digest("hex");
}

export function encodedTdba1Hex(encoded: EncodedTdba1Envelope): string {
  return bytesToHex(encoded.bytes);
}

export interface Tdba1StagingSink {
  write(chunk: Uint8Array): void | Promise<void>;
  commit?(): void | Promise<void>;
  abort?(reason: unknown): void | Promise<void>;
}

export interface Tdba1StreamMetadata {
  readonly header: TenantArtifactManifestHeader;
  readonly headerCanonicalJson: string;
  readonly headerByteLength: number;
  readonly plaintextByteLength: bigint;
  readonly plaintextSha256?: string;
}

function asUint8Array(chunk: unknown): Uint8Array {
  if (chunk instanceof Uint8Array) {
    return chunk;
  }
  if (typeof chunk === "string") {
    return new TextEncoder().encode(chunk);
  }
  throw artifactError("ARTIFACT_CORRUPT", "tdba1.stream", "artifact stream chunks must be Uint8Array values");
}

async function* zstdCompressChunks(input: AsyncIterable<Uint8Array>): AsyncIterable<Uint8Array> {
  const source = Readable.from(input, { objectMode: false });
  const compressed = source.pipe(createZstdCompress());
  source.once("error", (error) => compressed.destroy(error));
  for await (const chunk of compressed) {
    yield asUint8Array(chunk);
  }
}

async function* zstdDecompressChunks(input: AsyncIterable<Uint8Array>): AsyncIterable<Uint8Array> {
  const source = Readable.from(strictZstdFrameChunks(input), { objectMode: false });
  const decompressed = source.pipe(createZstdDecompress());
  source.once("error", (error) => decompressed.destroy(error));
  for await (const chunk of decompressed) {
    yield asUint8Array(chunk);
  }
}

async function* artifactStreamCorruptionErrors(input: AsyncIterable<Uint8Array>): AsyncIterable<Uint8Array> {
  try {
    yield* input;
  } catch (error) {
    if (error instanceof TenantDbError) {
      throw error;
    }
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.decodeStream", "artifact authentication or decompression failed");
  }
}

/**
 * Streaming encoder. The manifest must already contain measured plaintext length/digest,
 * matching the specification's staging-first production order. Consumers of this stream
 * must treat bytes as staging data until the iterator completes successfully.
 */
export async function* encodeTdba1EnvelopeStream(
  header: TenantArtifactManifestHeader,
  payload: AsyncIterable<Uint8Array>,
  options: Tdba1CodecOptions = {},
): AsyncIterable<Uint8Array> {
  validateTdba1Header(header);
  const headerCanonicalJson = canonicalTdba1HeaderJson(header);
  const headerBytes = new TextEncoder().encode(headerCanonicalJson);
  if (headerBytes.length > TDBA1_MAX_HEADER_BYTES) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.encodeStream", "canonical artifact header exceeds the 16 MiB tdba1 v1 limit");
  }
  const prefixBytes = tdba1Prefix(headerBytes.length);
  const aad = concatBytes(prefixBytes, headerBytes);

  let plaintextLength = 0n;
  const plaintextHash = createHash("sha256");
  async function* meteredPayload(): AsyncIterable<Uint8Array> {
    for await (const chunk of payload) {
      const bytes = asUint8Array(chunk);
      plaintextLength += BigInt(bytes.length);
      plaintextHash.update(bytes);
      yield bytes;
    }
  }

  const compressed = header.compression === "zstd" ? zstdCompressChunks(meteredPayload()) : meteredPayload();
  yield prefixBytes;
  yield headerBytes;

  if (header.encryption === undefined) {
    for await (const chunk of compressed) {
      yield chunk;
    }
  } else {
    const material = validateEncryptionMaterial(header, options.encryptionMaterial, "tdba1.encodeStream");
    const cipher = createCipheriv("aes-256-gcm", material.dataKey, material.nonce, { authTagLength: TDBA1_GCM_TAG_LENGTH });
    cipher.setAAD(aad);
    let encryptionInputLength = 0n;
    const cap = encryptedPayloadCap(options, "tdba1.encodeStream");
    for await (const chunk of compressed) {
      encryptionInputLength += BigInt(chunk.length);
      assertEncryptedPayloadWithinCap(encryptionInputLength, cap, "tdba1.encodeStream");
      const encryptedChunk = cipher.update(chunk);
      if (encryptedChunk.length !== 0) {
        yield new Uint8Array(encryptedChunk);
      }
    }
    const finalChunk = cipher.final();
    if (finalChunk.length !== 0) {
      yield new Uint8Array(finalChunk);
    }
    yield new Uint8Array(cipher.getAuthTag());
  }

  if (plaintextLength !== header.payloadByteLength) {
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.encodeStream", "payload byte length does not match manifest payloadByteLength");
  }
  if (header.encryption === undefined && plaintextHash.digest("hex") !== header.payloadSha256) {
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.encodeStream", "payload SHA-256 does not match manifest payloadSha256");
  }
}

interface ParsedEnvelopeStreamPrefix {
  readonly header: TenantArtifactManifestHeader;
  readonly headerCanonicalJson: string;
  readonly headerByteLength: number;
  readonly aad: Uint8Array;
  readonly payloadChunks: AsyncIterable<Uint8Array>;
}

async function parseTdba1StreamPrefix(envelope: AsyncIterable<Uint8Array>): Promise<ParsedEnvelopeStreamPrefix> {
  const iterator = envelope[Symbol.asyncIterator]();
  const chunks: Uint8Array[] = [];
  let bufferedLength = 0;
  while (bufferedLength < TDBA1_PREFIX_LENGTH) {
    const next = await iterator.next();
    if (next.done === true) {
      throw artifactError("ARTIFACT_CORRUPT", "tdba1.decodeStream", "artifact is truncated before the fixed envelope prefix");
    }
    const chunk = asUint8Array(next.value);
    chunks.push(chunk);
    bufferedLength += chunk.length;
  }
  const initial = concatBytes(...chunks);
  if (!bytesEqual(initial.slice(0, TDBA1_MAGIC_BYTES.length), TDBA1_MAGIC_BYTES)) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.decodeStream", "artifact magic is not TDBA1");
  }
  const headerByteLength = new DataView(initial.buffer, initial.byteOffset, initial.byteLength).getUint32(6, false);
  if (headerByteLength === 0) {
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.decodeStream", "artifact header length is zero");
  }
  if (headerByteLength > TDBA1_MAX_HEADER_BYTES) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.decodeStream", "canonical artifact header length exceeds the 16 MiB tdba1 v1 limit");
  }
  while (bufferedLength < TDBA1_PREFIX_LENGTH + headerByteLength) {
    const next = await iterator.next();
    if (next.done === true) {
      throw artifactError("ARTIFACT_CORRUPT", "tdba1.decodeStream", "artifact is truncated inside the canonical header");
    }
    const chunk = asUint8Array(next.value);
    chunks.push(chunk);
    bufferedLength += chunk.length;
  }
  const throughHeader = concatBytes(...chunks);
  const headerBytes = throughHeader.slice(TDBA1_PREFIX_LENGTH, TDBA1_PREFIX_LENGTH + headerByteLength);
  const carry = throughHeader.slice(TDBA1_PREFIX_LENGTH + headerByteLength);
  let headerDocument: unknown;
  let headerCanonicalJson: string;
  try {
    headerDocument = parseCanonicalJsonBytes(headerBytes);
    headerCanonicalJson = canonicalJson(headerDocument as JsonObject);
  } catch (error) {
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.decodeStream", error instanceof Error ? error.message : "artifact header is not canonical JSON");
  }
  const header = deserializeTdba1Header(headerDocument);
  const prefixBytes = throughHeader.slice(0, TDBA1_PREFIX_LENGTH);
  const aad = concatBytes(prefixBytes, headerBytes);

  async function* payloadChunks(): AsyncIterable<Uint8Array> {
    if (carry.length !== 0) {
      yield carry;
    }
    for (;;) {
      const next = await iterator.next();
      if (next.done === true) {
        return;
      }
      const chunk = asUint8Array(next.value);
      if (chunk.length !== 0) {
        yield chunk;
      }
    }
  }

  return { header, headerCanonicalJson, headerByteLength, aad, payloadChunks: payloadChunks() };
}

class TrailingTagSplitter {
  private tail: Uint8Array = new Uint8Array();

  feed(chunk: Uint8Array): Uint8Array[] {
    const combined = concatBytes(this.tail, chunk);
    if (combined.length <= TDBA1_GCM_TAG_LENGTH) {
      this.tail = combined;
      return [];
    }
    const safeLength = combined.length - TDBA1_GCM_TAG_LENGTH;
    const safe = combined.slice(0, safeLength);
    this.tail = combined.slice(safeLength);
    return safe.length === 0 ? [] : [safe];
  }

  finish(): Uint8Array {
    if (this.tail.length !== TDBA1_GCM_TAG_LENGTH) {
      throw artifactError("ARTIFACT_CORRUPT", "tdba1.decodeStream", "encrypted artifact is truncated before its authentication tag");
    }
    return this.tail;
  }
}

/**
 * Streaming decoder with staging semantics. Plaintext chunks are written only to the
 * caller-provided staging sink. commit() is called exclusively after the trailing GCM
 * tag, payload length, compression stream, and cleartext digest have all verified;
 * otherwise abort() is called and the staged bytes must be discarded.
 */
export async function decodeTdba1EnvelopeStreamToStaging(
  envelope: AsyncIterable<Uint8Array>,
  sink: Tdba1StagingSink,
  options: Tdba1CodecOptions = {},
): Promise<Tdba1StreamMetadata> {
  try {
    const parsed = await parseTdba1StreamPrefix(envelope);
    const { header } = parsed;

    async function* processedPayload(): AsyncIterable<Uint8Array> {
      if (header.encryption === undefined) {
        yield* parsed.payloadChunks;
        return;
      }
      const material = validateEncryptionMaterial(header, options.encryptionMaterial, "tdba1.decodeStream");
      const splitter = new TrailingTagSplitter();
      let encryptionInputLength = 0n;
      const cap = encryptedPayloadCap(options, "tdba1.decodeStream");
      const decipher = createDecipheriv("aes-256-gcm", material.dataKey, material.nonce, { authTagLength: TDBA1_GCM_TAG_LENGTH });
      decipher.setAAD(parsed.aad);
      for await (const chunk of parsed.payloadChunks) {
        for (const safeChunk of splitter.feed(chunk)) {
          encryptionInputLength += BigInt(safeChunk.length);
          assertEncryptedPayloadWithinCap(encryptionInputLength, cap, "tdba1.decodeStream");
          const plaintext = decipher.update(safeChunk);
          if (plaintext.length !== 0) {
            yield new Uint8Array(plaintext);
          }
        }
      }
      decipher.setAuthTag(splitter.finish());
      const finalPlaintext = decipher.final();
      if (finalPlaintext.length !== 0) {
        yield new Uint8Array(finalPlaintext);
      }
    }

    const plaintextStream = artifactStreamCorruptionErrors(header.compression === "zstd" ? zstdDecompressChunks(processedPayload()) : processedPayload());
    let plaintextLength = 0n;
    const plaintextHash = createHash("sha256");
    for await (const chunk of plaintextStream) {
      plaintextLength += BigInt(chunk.length);
      plaintextHash.update(chunk);
      await sink.write(chunk);
    }

    if (plaintextLength !== header.payloadByteLength) {
      throw artifactError("ARTIFACT_CORRUPT", "tdba1.decodeStream", "decoded payload byte length does not match manifest payloadByteLength");
    }
    const plaintextSha256 = plaintextHash.digest("hex");
    if (header.encryption === undefined && plaintextSha256 !== header.payloadSha256) {
      throw artifactError("ARTIFACT_CORRUPT", "tdba1.decodeStream", "decoded payload SHA-256 does not match manifest payloadSha256");
    }
    await sink.commit?.();
    return {
      header,
      headerCanonicalJson: parsed.headerCanonicalJson,
      headerByteLength: parsed.headerByteLength,
      plaintextByteLength: plaintextLength,
      ...(header.encryption === undefined ? { plaintextSha256 } : {}),
    };
  } catch (error) {
    try {
      await sink.abort?.(error);
    } catch {
      // Staging cleanup failure is important, but the artifact authentication/validation
      // failure is the primary typed error and must not be masked.
    }
    throw error;
  }
}
