import { createCipheriv, createDecipheriv, createHash, createHmac, randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import type { CallOptions } from "../core/call-options.js";
import { assertOperationCanStart } from "../core/call-options.js";
import { canonicalJson, type JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { KeyDestructionReceipt, KeyProvider, KeyState } from "../core/ports.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";

const WRAP_MAGIC = new Uint8Array([0x54, 0x44, 0x4b, 0x57, 0x31]);
const NONCE_LENGTH = 12;
const TAG_LENGTH = 16;
const KEY_LENGTH = 32;

function keyError(op: string, message: string): TenantDbError {
  return new TenantDbError("ARTIFACT_ACCESS_DENIED", { op, backend: "transport", retryable: false, message });
}

function wrappingKey(masterKey: Uint8Array, keyId: string): Uint8Array {
  return new Uint8Array(createHmac("sha256", masterKey).update(`tenant-db-key-wrap-v1\0${keyId}`, "utf8").digest());
}

function assertKeyId(keyId: string, op: string): void {
  if (!/^[A-Za-z0-9._/-]{1,160}$/.test(keyId) || keyId.includes("..")) {
    throw keyError(op, "keyId is not a safe opaque key-custody reference");
  }
}

function validateDataKey(dataKey: Uint8Array, op: string): void {
  if (dataKey.length !== KEY_LENGTH) {
    throw new TenantDbError("ARTIFACT_FORMAT_UNSUPPORTED", { op, backend: "transport", retryable: false, message: "AES-256-GCM data keys must be exactly 32 bytes" });
  }
}

function encodeWrapped(nonce: Uint8Array, ciphertext: Uint8Array, tag: Uint8Array): Uint8Array {
  const result = new Uint8Array(WRAP_MAGIC.length + nonce.length + ciphertext.length + tag.length);
  result.set(WRAP_MAGIC, 0);
  result.set(nonce, WRAP_MAGIC.length);
  result.set(ciphertext, WRAP_MAGIC.length + nonce.length);
  result.set(tag, WRAP_MAGIC.length + nonce.length + ciphertext.length);
  return result;
}

function decodeWrapped(wrapped: Uint8Array, op: string): { nonce: Uint8Array; ciphertext: Uint8Array; tag: Uint8Array } {
  const expectedLength = WRAP_MAGIC.length + NONCE_LENGTH + KEY_LENGTH + TAG_LENGTH;
  if (wrapped.length !== expectedLength || !WRAP_MAGIC.every((byte, index) => wrapped[index] === byte)) {
    throw new TenantDbError("ARTIFACT_CORRUPT", { op, backend: "transport", retryable: false, message: "wrapped data key is malformed" });
  }
  return {
    nonce: wrapped.slice(WRAP_MAGIC.length, WRAP_MAGIC.length + NONCE_LENGTH),
    ciphertext: wrapped.slice(WRAP_MAGIC.length + NONCE_LENGTH, wrapped.length - TAG_LENGTH),
    tag: wrapped.slice(wrapped.length - TAG_LENGTH),
  };
}

export interface LocalKeyProviderOptions {
  readonly masterKey?: Uint8Array;
  readonly keyFile?: string;
  readonly stateFile?: string;
  readonly initialStates?: Readonly<Record<string, KeyState>>;
}

export class LocalKeyProvider implements KeyProvider {
  private readonly masterKey: Uint8Array;
  private readonly stateFile: string | undefined;
  private readonly states = new Map<string, KeyState>();

  constructor(options: LocalKeyProviderOptions) {
    let masterKey = options.masterKey;
    if (masterKey === undefined && options.keyFile !== undefined) {
      mkdirSync(path.dirname(options.keyFile), { recursive: true, mode: 0o700 });
      if (!existsSync(options.keyFile)) {
        writeFileSync(options.keyFile, randomBytes(KEY_LENGTH), { mode: 0o600, flag: "wx" });
      }
      chmodSync(options.keyFile, 0o600);
      masterKey = new Uint8Array(readFileSync(options.keyFile));
    }
    if (masterKey === undefined || masterKey.length !== KEY_LENGTH) {
      throw keyError("LocalKeyProvider.constructor", "local key provider requires exactly one 32-byte master key or keyFile");
    }
    this.masterKey = new Uint8Array(masterKey);
    this.stateFile = options.stateFile;
    for (const [keyId, state] of Object.entries(options.initialStates ?? {})) this.states.set(keyId, state);
    if (this.stateFile !== undefined && existsSync(this.stateFile)) {
      const parsed = JSON.parse(readFileSync(this.stateFile, "utf8")) as Record<string, unknown>;
      for (const [keyId, state] of Object.entries(parsed)) {
        if (state === "active" || state === "rotating" || state === "retired" || state === "destroyed") this.states.set(keyId, state);
      }
    }
  }

  private persistStates(): void {
    if (this.stateFile === undefined) return;
    mkdirSync(path.dirname(this.stateFile), { recursive: true, mode: 0o700 });
    const document = Object.fromEntries([...this.states.entries()].sort(([a], [b]) => a.localeCompare(b)));
    writeFileSync(this.stateFile, canonicalJson(document as JsonObject), { mode: 0o600 });
    chmodSync(this.stateFile, 0o600);
  }

  private assertUsable(keyId: string, op: string, wrapping: boolean): KeyState {
    assertKeyId(keyId, op);
    const state = this.states.get(keyId) ?? "active";
    if (state === "destroyed" || (wrapping && state === "retired")) {
      throw keyError(op, `key is ${state}`);
    }
    return state;
  }

  async wrapDataKey(keyId: string, plaintextDataKey: Uint8Array, options?: CallOptions): Promise<Uint8Array> {
    const op = "LocalKeyProvider.wrapDataKey";
    assertOperationCanStart(options, op);
    this.assertUsable(keyId, op, true);
    validateDataKey(plaintextDataKey, op);
    const key = wrappingKey(this.masterKey, keyId);
    const nonce = new Uint8Array(randomBytes(NONCE_LENGTH));
    const cipher = createCipheriv("aes-256-gcm", key, nonce, { authTagLength: TAG_LENGTH });
    cipher.setAAD(new TextEncoder().encode(keyId));
    const ciphertext = new Uint8Array(cipher.update(plaintextDataKey));
    const finalChunk = new Uint8Array(cipher.final());
    const combined = new Uint8Array(ciphertext.length + finalChunk.length);
    combined.set(ciphertext, 0);
    combined.set(finalChunk, ciphertext.length);
    return encodeWrapped(nonce, combined, new Uint8Array(cipher.getAuthTag()));
  }

  async unwrapDataKey(keyId: string, wrappedDataKey: Uint8Array, options?: CallOptions): Promise<Uint8Array> {
    const op = "LocalKeyProvider.unwrapDataKey";
    assertOperationCanStart(options, op);
    this.assertUsable(keyId, op, false);
    const decoded = decodeWrapped(wrappedDataKey, op);
    try {
      const decipher = createDecipheriv("aes-256-gcm", wrappingKey(this.masterKey, keyId), decoded.nonce, { authTagLength: TAG_LENGTH });
      decipher.setAAD(new TextEncoder().encode(keyId));
      decipher.setAuthTag(decoded.tag);
      const plaintext = new Uint8Array(decipher.update(decoded.ciphertext));
      const finalChunk = new Uint8Array(decipher.final());
      const combined = new Uint8Array(plaintext.length + finalChunk.length);
      combined.set(plaintext, 0);
      combined.set(finalChunk, plaintext.length);
      validateDataKey(combined, op);
      return combined;
    } catch (error) {
      if (error instanceof TenantDbError) throw error;
      throw new TenantDbError("ARTIFACT_CORRUPT", { op, backend: "transport", retryable: false, message: "wrapped data key authentication failed" });
    }
  }

  async getKeyState(keyId: string, options?: CallOptions): Promise<KeyState> {
    const op = "LocalKeyProvider.getKeyState";
    assertOperationCanStart(options, op);
    assertKeyId(keyId, op);
    return this.states.get(keyId) ?? "active";
  }

  async destroyKey(keyId: string, evidence: JsonObject, options?: CallOptions): Promise<KeyDestructionReceipt> {
    const op = "LocalKeyProvider.destroyKey";
    assertOperationCanStart(options, op);
    assertKeyId(keyId, op);
    this.states.set(keyId, "destroyed");
    this.persistStates();
    return {
      keyId,
      destroyedAt: epochMillisecondsToTimestamp(Date.now()),
      evidenceHash: createHash("sha256").update(canonicalJson(evidence), "utf8").digest("hex"),
    };
  }
}

export class DeterministicKeyProvider implements KeyProvider {
  private readonly local: LocalKeyProvider;
  private readonly masterKey: Uint8Array;

  constructor(masterKey: Uint8Array = new Uint8Array(KEY_LENGTH).fill(7), initialStates?: Readonly<Record<string, KeyState>>) {
    this.masterKey = new Uint8Array(masterKey);
    this.local = new LocalKeyProvider({ masterKey, ...(initialStates === undefined ? {} : { initialStates }) });
  }

  async wrapDataKey(keyId: string, plaintextDataKey: Uint8Array, options?: CallOptions): Promise<Uint8Array> {
    const op = "DeterministicKeyProvider.wrapDataKey";
    assertOperationCanStart(options, op);
    validateDataKey(plaintextDataKey, op);
    const state = await this.local.getKeyState(keyId, options);
    if (state === "destroyed" || state === "retired") throw keyError(op, `key is ${state}`);
    const key = wrappingKey(this.masterKey, keyId);
    const nonce = new Uint8Array(createHmac("sha256", key).update(plaintextDataKey).digest().subarray(0, NONCE_LENGTH));
    const cipher = createCipheriv("aes-256-gcm", key, nonce, { authTagLength: TAG_LENGTH });
    cipher.setAAD(new TextEncoder().encode(keyId));
    const ciphertext = new Uint8Array(cipher.update(plaintextDataKey));
    const finalChunk = new Uint8Array(cipher.final());
    const combined = new Uint8Array(ciphertext.length + finalChunk.length);
    combined.set(ciphertext, 0);
    combined.set(finalChunk, ciphertext.length);
    return encodeWrapped(nonce, combined, new Uint8Array(cipher.getAuthTag()));
  }

  unwrapDataKey(keyId: string, wrappedDataKey: Uint8Array, options?: CallOptions): Promise<Uint8Array> {
    return this.local.unwrapDataKey(keyId, wrappedDataKey, options);
  }

  getKeyState(keyId: string, options?: CallOptions): Promise<KeyState> {
    return this.local.getKeyState(keyId, options);
  }

  destroyKey(keyId: string, evidence: JsonObject, options?: CallOptions): Promise<KeyDestructionReceipt> {
    return this.local.destroyKey(keyId, evidence, options);
  }
}
