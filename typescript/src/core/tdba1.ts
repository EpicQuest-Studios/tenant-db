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

export interface Tdba1EncryptionMaterial {
  /** Raw 256-bit AES-GCM data key. Callers must protect it and never log it. */
  readonly dataKey: Uint8Array;
  /** The exact 96-bit nonce whose base64url form is present in the manifest header. */
  readonly nonce: Uint8Array;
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
    if (header.payloadByteLength > TDBA1_MAX_ENCRYPTED_PAYLOAD_BYTES) {
      throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateHeader", "encrypted payloadByteLength exceeds the 32 GiB tdba1 v1 limit");
    }
  } else if (header.payloadSha256 === undefined) {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateHeader", "unencrypted artifact headers must include payloadSha256");
  }
  if (header.compression !== "none" && header.compression !== "zstd") {
    throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.validateHeader", "compression must be none or zstd");
  }
  return header;
}

export function deserializeTdba1Header(document: unknown): TenantArtifactManifestHeader {
  try {
    return validateTdba1Header(tenantArtifactManifestHeaderCodec.deserialize(document));
  } catch (error) {
    if (error instanceof TenantDbError) {
      throw error;
    }
    throw artifactError("ARTIFACT_CORRUPT", "tdba1.deserializeHeader", error instanceof Error ? error.message : "invalid artifact header");
  }
}

export function canonicalTdba1HeaderJson(header: TenantArtifactManifestHeader): string {
  validateTdba1Header(header);
  return canonicalJson(tenantArtifactManifestHeaderCodec.serialize(header));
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

export function encodeTdba1Envelope(
  header: TenantArtifactManifestHeader,
  payload: Uint8Array,
  options: { readonly encryptionMaterial?: Tdba1EncryptionMaterial } = {},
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
  const prefix = tdba1Prefix(headerBytes.length);
  const aad = concatBytes(prefix, headerBytes);

  let processedPayload: Uint8Array;
  if (header.compression === "zstd") {
    processedPayload = new Uint8Array(zstdCompressSync(payload));
  } else {
    processedPayload = new Uint8Array(payload);
  }

  let storedPayload: Uint8Array;
  if (header.encryption === undefined) {
    storedPayload = processedPayload;
  } else {
    if (BigInt(processedPayload.length) > TDBA1_MAX_ENCRYPTED_PAYLOAD_BYTES) {
      throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.encode", "AES-256-GCM input exceeds the 32 GiB tdba1 v1 limit");
    }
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
  options: { readonly encryptionMaterial?: Tdba1EncryptionMaterial } = {},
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
    if (BigInt(ciphertext.length) > TDBA1_MAX_ENCRYPTED_PAYLOAD_BYTES) {
      throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.decode", "AES-256-GCM input exceeds the 32 GiB tdba1 v1 limit");
    }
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
  const compressed = Readable.from(input, { objectMode: false }).pipe(createZstdCompress());
  for await (const chunk of compressed) {
    yield asUint8Array(chunk);
  }
}

async function* zstdDecompressChunks(input: AsyncIterable<Uint8Array>): AsyncIterable<Uint8Array> {
  const decompressed = Readable.from(input, { objectMode: false }).pipe(createZstdDecompress());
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
  options: { readonly encryptionMaterial?: Tdba1EncryptionMaterial } = {},
): AsyncIterable<Uint8Array> {
  validateTdba1Header(header);
  const headerCanonicalJson = canonicalTdba1HeaderJson(header);
  const headerBytes = new TextEncoder().encode(headerCanonicalJson);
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
    for await (const chunk of compressed) {
      encryptionInputLength += BigInt(chunk.length);
      if (encryptionInputLength > TDBA1_MAX_ENCRYPTED_PAYLOAD_BYTES) {
        throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.encodeStream", "AES-256-GCM input exceeds the 32 GiB tdba1 v1 limit");
      }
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
  options: { readonly encryptionMaterial?: Tdba1EncryptionMaterial } = {},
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
      const decipher = createDecipheriv("aes-256-gcm", material.dataKey, material.nonce, { authTagLength: TDBA1_GCM_TAG_LENGTH });
      decipher.setAAD(parsed.aad);
      for await (const chunk of parsed.payloadChunks) {
        for (const safeChunk of splitter.feed(chunk)) {
          encryptionInputLength += BigInt(safeChunk.length);
          if (encryptionInputLength > TDBA1_MAX_ENCRYPTED_PAYLOAD_BYTES) {
            throw artifactError("ARTIFACT_FORMAT_UNSUPPORTED", "tdba1.decodeStream", "AES-256-GCM input exceeds the 32 GiB tdba1 v1 limit");
          }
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
