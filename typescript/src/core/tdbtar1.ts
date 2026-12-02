import { compareUtf8Strings } from "./canonical-json.js";
import { concatBytes } from "./bytes.js";
import { TenantDbError } from "./errors.js";

export const TDBTAR1_BLOCK_SIZE = 512;
export const TDBTAR1_MAX_MEMBER_BYTES = 8589934592n;
export const TDBTAR1_MEMBER_NAME_PATTERN = /^[A-Za-z0-9._/-]{1,100}$/;

export interface Tdbtar1EntryInput {
  readonly name: string;
  readonly data: Uint8Array;
}

export interface Tdbtar1StreamEntryInput {
  readonly name: string;
  readonly byteLength: number;
  readonly stream: AsyncIterable<Uint8Array>;
}

export interface Tdbtar1EntryInfo {
  readonly name: string;
  readonly byteLength: number;
  readonly dataOffset: number;
}

export interface Tdbtar1ValidationResult {
  readonly entries: readonly Tdbtar1EntryInfo[];
  readonly byteLength: number;
}

function tarError(code: "ARTIFACT_CORRUPT" | "ARTIFACT_FORMAT_UNSUPPORTED", message: string): TenantDbError {
  return new TenantDbError(code, {
    op: "tdbtar1.validate",
    backend: "transport",
    retryable: false,
    message,
  });
}

function profileError(message: string): TenantDbError {
  return tarError("ARTIFACT_FORMAT_UNSUPPORTED", message);
}

function corruptError(message: string): TenantDbError {
  return tarError("ARTIFACT_CORRUPT", message);
}

function isZeroBlock(block: Uint8Array): boolean {
  return block.every((byte) => byte === 0);
}

function bytesToAscii(bytes: Uint8Array): string {
  return Array.from(bytes, (byte) => String.fromCharCode(byte)).join("");
}

function expectBytes(block: Uint8Array, offset: number, length: number, expected: Uint8Array, label: string): void {
  for (let index = 0; index < length; index += 1) {
    if ((block[offset + index] ?? 0) !== (expected[index] ?? 0)) {
      throw profileError(`tar header ${label} is not the deterministic tdbtar1 value`);
    }
  }
}

function expectZeroRange(block: Uint8Array, offset: number, length: number, label: string): void {
  for (let index = 0; index < length; index += 1) {
    if ((block[offset + index] ?? 0) !== 0) {
      throw profileError(`tar header ${label} must be empty/zero in tdbtar1`);
    }
  }
}

function octalField(value: number | bigint, width: number): Uint8Array {
  const digits = value.toString(8).padStart(width - 1, "0");
  if (digits.length !== width - 1) {
    throw new RangeError(`octal value does not fit in ${width} tar bytes`);
  }
  const result = new Uint8Array(width);
  for (let index = 0; index < digits.length; index += 1) {
    result[index] = digits.charCodeAt(index);
  }
  result[width - 1] = 0;
  return result;
}

function checksumField(value: number): Uint8Array {
  const digits = value.toString(8).padStart(6, "0");
  if (digits.length > 6) {
    throw new RangeError("tar checksum does not fit deterministic six-digit tdbtar1 field");
  }
  const result = new Uint8Array(8);
  for (let index = 0; index < 6; index += 1) {
    result[index] = digits.charCodeAt(index);
  }
  result[6] = 0;
  result[7] = 0x20;
  return result;
}

function parseOctalField(block: Uint8Array, offset: number, width: number, label: string): number {
  if (block[offset + width - 1] !== 0) {
    throw profileError(`tar header ${label} must be NUL-terminated octal`);
  }
  for (let index = 0; index < width - 1; index += 1) {
    const byte = block[offset + index] ?? 0;
    if (byte < 0x30 || byte > 0x37) {
      throw profileError(`tar header ${label} must contain zero-padded octal digits`);
    }
  }
  const text = bytesToAscii(block.slice(offset, offset + width - 1));
  if (!/^0+$/.test(text) && !/^0*[1-7][0-7]*$/.test(text)) {
    throw profileError(`tar header ${label} is not canonical zero-padded octal`);
  }
  return Number.parseInt(text, 8);
}

function validateMemberName(name: string): string {
  if (!TDBTAR1_MEMBER_NAME_PATTERN.test(name)) {
    throw profileError("member name does not match ^[A-Za-z0-9._/-]{1,100}$");
  }
  if (name.startsWith("/") || name.startsWith(".")) {
    throw profileError("member name must be relative and must not start with '/' or '.'");
  }
  if (name.endsWith("/")) {
    throw profileError("directories are not semantic tdbtar1 payload entries");
  }
  if (name.split("/").some((segment) => segment.length === 0)) {
    throw profileError("member name must not contain empty interior path segments");
  }
  if (name.split("/").includes("..")) {
    throw profileError("member name must not contain a '..' path segment");
  }
  return name;
}

function readMemberName(block: Uint8Array): string {
  const zeroIndex = block.slice(0, 100).indexOf(0);
  if (zeroIndex === -1) {
    throw profileError("member name must be NUL-terminated within 100 bytes");
  }
  expectZeroRange(block, zeroIndex + 1, 100 - zeroIndex - 1, "name padding");
  const name = bytesToAscii(block.slice(0, zeroIndex));
  return validateMemberName(name);
}

function checksumForHeader(block: Uint8Array): number {
  let sum = 0;
  for (let index = 0; index < TDBTAR1_BLOCK_SIZE; index += 1) {
    sum += index >= 148 && index < 156 ? 0x20 : (block[index] ?? 0);
  }
  return sum;
}

function writeAscii(target: Uint8Array, offset: number, value: string): void {
  for (let index = 0; index < value.length; index += 1) {
    target[offset + index] = value.charCodeAt(index);
  }
}

function writeOctal(target: Uint8Array, offset: number, width: number, value: number | bigint): void {
  target.set(octalField(value, width), offset);
}

function buildHeader(name: string, byteLength: number): Uint8Array {
  const header = new Uint8Array(TDBTAR1_BLOCK_SIZE);
  const nameBytes = new TextEncoder().encode(name);
  if (nameBytes.length > 100) {
    throw profileError("member name exceeds 100 bytes");
  }
  header.set(nameBytes, 0);
  writeOctal(header, 100, 8, 0o644);
  writeOctal(header, 108, 8, 0);
  writeOctal(header, 116, 8, 0);
  writeOctal(header, 124, 12, byteLength);
  writeOctal(header, 136, 12, 0);
  header[156] = 0x30;
  writeAscii(header, 257, "ustar");
  header[262] = 0;
  writeAscii(header, 263, "00");
  writeOctal(header, 329, 8, 0);
  writeOctal(header, 337, 8, 0);
  for (let index = 148; index < 156; index += 1) {
    header[index] = 0x20;
  }
  header.set(checksumField(checksumForHeader(header)), 148);
  return header;
}

export function validateTdbtar1EntryName(name: string): string {
  return validateMemberName(name);
}

function validateMemberForBuild(name: string, byteLength: number, seen: ReadonlySet<string>): void {
  validateMemberName(name);
  if (seen.has(name)) {
    throw profileError(`duplicate member name ${name}`);
  }
  if (!Number.isSafeInteger(byteLength) || byteLength < 0 || BigInt(byteLength) >= TDBTAR1_MAX_MEMBER_BYTES) {
    throw profileError("single tdbtar1 member size must be a safe integer strictly below 8 GiB");
  }
}

function memberPaddingLength(byteLength: number): number {
  return (TDBTAR1_BLOCK_SIZE - (byteLength % TDBTAR1_BLOCK_SIZE)) % TDBTAR1_BLOCK_SIZE;
}

export function buildTdbtar1Archive(entries: readonly Tdbtar1EntryInput[]): Uint8Array {
  const sorted = [...entries].sort((left, right) => compareUtf8Strings(left.name, right.name));
  const seen = new Set<string>();
  const chunks: Uint8Array[] = [];
  for (const entry of sorted) {
    validateMemberForBuild(entry.name, entry.data.length, seen);
    seen.add(entry.name);
    chunks.push(buildHeader(entry.name, entry.data.length));
    chunks.push(entry.data);
    const paddingLength = memberPaddingLength(entry.data.length);
    if (paddingLength !== 0) {
      chunks.push(new Uint8Array(paddingLength));
    }
  }
  chunks.push(new Uint8Array(TDBTAR1_BLOCK_SIZE * 2));
  return concatBytes(...chunks);
}

/**
 * Streaming tdbtar1 producer for large archives. Entries are sorted by metadata only;
 * member payload bytes are consumed one entry at a time and are never buffered as a whole.
 */
export async function* buildTdbtar1Stream(entries: readonly Tdbtar1StreamEntryInput[]): AsyncIterable<Uint8Array> {
  const sorted = [...entries].sort((left, right) => compareUtf8Strings(left.name, right.name));
  const seen = new Set<string>();
  for (const entry of sorted) {
    validateMemberForBuild(entry.name, entry.byteLength, seen);
    seen.add(entry.name);
    yield buildHeader(entry.name, entry.byteLength);
    let actualLength = 0;
    for await (const chunk of entry.stream) {
      if (!(chunk instanceof Uint8Array)) {
        throw corruptError("tdbtar1 member streams must yield Uint8Array chunks");
      }
      actualLength += chunk.length;
      if (actualLength > entry.byteLength) {
        throw corruptError(`tdbtar1 member ${entry.name} stream exceeds its declared byteLength`);
      }
      if (chunk.length !== 0) {
        yield chunk;
      }
    }
    if (actualLength !== entry.byteLength) {
      throw corruptError(`tdbtar1 member ${entry.name} stream ended before its declared byteLength`);
    }
    const paddingLength = memberPaddingLength(entry.byteLength);
    if (paddingLength !== 0) {
      yield new Uint8Array(paddingLength);
    }
  }
  yield new Uint8Array(TDBTAR1_BLOCK_SIZE * 2);
}

function validateHeader(block: Uint8Array): { readonly name: string; readonly byteLength: number } {
  const name = readMemberName(block);
  const expectedMode = octalField(0o644, 8);
  const expectedZero8 = octalField(0, 8);
  expectBytes(block, 100, 8, expectedMode, "mode");
  expectBytes(block, 108, 8, expectedZero8, "uid");
  expectBytes(block, 116, 8, expectedZero8, "gid");
  const byteLength = parseOctalField(block, 124, 12, "size");
  if (BigInt(byteLength) >= TDBTAR1_MAX_MEMBER_BYTES) {
    throw profileError("single tdbtar1 member size must be strictly below 8 GiB");
  }
  const zeroMtime = octalField(0, 12);
  expectBytes(block, 136, 12, zeroMtime, "mtime");
  if ((block[156] ?? 0) !== 0x30) {
    throw profileError("typeflag must be ASCII '0'; links, directories, devices, PAX/GNU extensions, and sparse entries are forbidden");
  }
  expectZeroRange(block, 157, 100, "linkname");
  expectBytes(block, 257, 6, new Uint8Array([0x75, 0x73, 0x74, 0x61, 0x72, 0x00]), "magic");
  expectBytes(block, 263, 2, new Uint8Array([0x30, 0x30]), "version");
  expectZeroRange(block, 265, 32, "uname");
  expectZeroRange(block, 297, 32, "gname");
  expectBytes(block, 329, 8, expectedZero8, "devmajor");
  expectBytes(block, 337, 8, expectedZero8, "devminor");
  expectZeroRange(block, 345, 155, "prefix");
  expectZeroRange(block, 500, 12, "header padding");
  const expectedChecksum = checksumField(checksumForHeader(block));
  expectBytes(block, 148, 8, expectedChecksum, "checksum");
  return { name, byteLength };
}

export function validateTdbtar1Archive(archive: Uint8Array): Tdbtar1ValidationResult {
  if (archive.length % TDBTAR1_BLOCK_SIZE !== 0) {
    throw corruptError("tar archive length is not a multiple of 512 bytes");
  }
  if (archive.length < TDBTAR1_BLOCK_SIZE * 2) {
    throw corruptError("tar archive is truncated before its zero end blocks");
  }
  const entries: Tdbtar1EntryInfo[] = [];
  let offset = 0;
  let previousName: string | undefined;
  for (;;) {
    if (offset + TDBTAR1_BLOCK_SIZE > archive.length) {
      throw corruptError("tar archive is truncated inside a member header");
    }
    const block = archive.slice(offset, offset + TDBTAR1_BLOCK_SIZE);
    if (isZeroBlock(block)) {
      if (archive.length - offset !== TDBTAR1_BLOCK_SIZE * 2) {
        throw profileError("tdbtar1 archives must end with exactly two zero blocks and no trailing padding");
      }
      if (!isZeroBlock(archive.slice(offset + TDBTAR1_BLOCK_SIZE, offset + TDBTAR1_BLOCK_SIZE * 2))) {
        throw profileError("tdbtar1 second end block must be zero");
      }
      return { entries, byteLength: archive.length };
    }
    const header = validateHeader(block);
    if (previousName !== undefined && compareUtf8Strings(previousName, header.name) >= 0) {
      throw profileError("tdbtar1 member names must be sorted strictly in UTF-8 byte order");
    }
    previousName = header.name;
    const dataOffset = offset + TDBTAR1_BLOCK_SIZE;
    const paddedLength = Math.ceil(header.byteLength / TDBTAR1_BLOCK_SIZE) * TDBTAR1_BLOCK_SIZE;
    const nextOffset = dataOffset + paddedLength;
    if (nextOffset > archive.length) {
      throw corruptError("tar archive is truncated inside member data");
    }
    for (let index = dataOffset + header.byteLength; index < nextOffset; index += 1) {
      if ((archive[index] ?? 0) !== 0) {
        throw profileError("member data padding must be zero");
      }
    }
    entries.push({ name: header.name, byteLength: header.byteLength, dataOffset });
    offset = nextOffset;
  }
}

class TarChunkCursor {
  private readonly iterator: AsyncIterator<Uint8Array>;
  private chunk: Uint8Array | undefined;
  private chunkOffset = 0;
  private inputEnded = false;

  constructor(input: AsyncIterable<Uint8Array>) {
    this.iterator = input[Symbol.asyncIterator]();
  }

  private async ensureChunk(): Promise<boolean> {
    for (;;) {
      if (this.chunk !== undefined && this.chunkOffset < this.chunk.length) {
        return true;
      }
      if (this.inputEnded) {
        return false;
      }
      const next = await this.iterator.next();
      if (next.done === true) {
        this.inputEnded = true;
        return false;
      }
      if (!(next.value instanceof Uint8Array)) {
        throw corruptError("tdbtar1 archive streams must yield Uint8Array chunks");
      }
      if (next.value.length !== 0) {
        this.chunk = next.value;
        this.chunkOffset = 0;
      }
    }
  }

  async readBlock(truncationMessage: string): Promise<Uint8Array> {
    const result = new Uint8Array(TDBTAR1_BLOCK_SIZE);
    let written = 0;
    while (written < TDBTAR1_BLOCK_SIZE) {
      if (!(await this.ensureChunk())) {
        throw corruptError(truncationMessage);
      }
      const chunk = this.chunk;
      if (chunk === undefined) {
        throw new TypeError("tdbtar1 stream cursor invariant violation");
      }
      const count = Math.min(TDBTAR1_BLOCK_SIZE - written, chunk.length - this.chunkOffset);
      result.set(chunk.slice(this.chunkOffset, this.chunkOffset + count), written);
      this.chunkOffset += count;
      written += count;
    }
    return result;
  }

  async skipBytes(byteLength: number, truncationMessage: string, mustBeZero: boolean): Promise<void> {
    let remaining = byteLength;
    while (remaining > 0) {
      if (!(await this.ensureChunk())) {
        throw corruptError(truncationMessage);
      }
      const chunk = this.chunk;
      if (chunk === undefined) {
        throw new TypeError("tdbtar1 stream cursor invariant violation");
      }
      const count = Math.min(remaining, chunk.length - this.chunkOffset);
      if (mustBeZero) {
        for (let index = this.chunkOffset; index < this.chunkOffset + count; index += 1) {
          if ((chunk[index] ?? 0) !== 0) {
            throw profileError("member data padding must be zero");
          }
        }
      }
      this.chunkOffset += count;
      remaining -= count;
    }
  }

  async hasMoreBytes(): Promise<boolean> {
    return this.ensureChunk();
  }
}

/**
 * Streaming tdbtar1 validator. Member payloads are skipped incrementally rather than
 * materialized, while headers, ordering, lexical profile rules, padding, and the exact
 * two-zero-block trailer are still fully validated.
 */
export async function validateTdbtar1Stream(archive: AsyncIterable<Uint8Array>): Promise<Tdbtar1ValidationResult> {
  const cursor = new TarChunkCursor(archive);
  const entries: Tdbtar1EntryInfo[] = [];
  let offset = 0;
  let previousName: string | undefined;
  for (;;) {
    const block = await cursor.readBlock("tar archive is truncated inside a member header or before its zero end blocks");
    offset += TDBTAR1_BLOCK_SIZE;
    if (isZeroBlock(block)) {
      const secondEndBlock = await cursor.readBlock("tar archive is truncated before its second zero end block");
      offset += TDBTAR1_BLOCK_SIZE;
      if (!isZeroBlock(secondEndBlock)) {
        throw profileError("tdbtar1 second end block must be zero");
      }
      if (await cursor.hasMoreBytes()) {
        throw profileError("tdbtar1 archives must end with exactly two zero blocks and no trailing bytes");
      }
      return { entries, byteLength: offset };
    }
    const header = validateHeader(block);
    if (previousName !== undefined && compareUtf8Strings(previousName, header.name) >= 0) {
      throw profileError("tdbtar1 member names must be sorted strictly in UTF-8 byte order");
    }
    previousName = header.name;
    const dataOffset = offset;
    const paddingLength = memberPaddingLength(header.byteLength);
    await cursor.skipBytes(header.byteLength, "tar archive is truncated inside member data", false);
    await cursor.skipBytes(paddingLength, "tar archive is truncated inside member data padding", true);
    offset += header.byteLength + paddingLength;
    entries.push({ name: header.name, byteLength: header.byteLength, dataOffset });
  }
}
