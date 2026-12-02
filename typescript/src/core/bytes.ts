export class ByteEncodingError extends Error {
  readonly kind = "invalid-byte-encoding";

  constructor(message: string) {
    super(message);
    this.name = "ByteEncodingError";
  }
}

export function hexToBytes(value: string): Uint8Array {
  if (!/^(?:[0-9a-f]{2})*$/.test(value)) {
    throw new ByteEncodingError("hex input must contain an even number of lowercase hexadecimal characters");
  }
  const result = new Uint8Array(value.length / 2);
  for (let index = 0; index < result.length; index += 1) {
    result[index] = Number.parseInt(value.slice(index * 2, index * 2 + 2), 16);
  }
  return result;
}

export function bytesToHex(value: Uint8Array): string {
  return Array.from(value, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

export function base64UrlToBytes(value: string): Uint8Array {
  if (!/^[A-Za-z0-9_-]*$/.test(value) || value.includes("=")) {
    throw new ByteEncodingError("base64url input must use the URL-safe alphabet without padding");
  }
  return new Uint8Array(Buffer.from(value, "base64url"));
}

export function bytesToBase64Url(value: Uint8Array): string {
  return Buffer.from(value).toString("base64url");
}

export function concatBytes(...chunks: readonly Uint8Array[]): Uint8Array {
  const length = chunks.reduce((sum, chunk) => sum + chunk.length, 0);
  const result = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    result.set(chunk, offset);
    offset += chunk.length;
  }
  return result;
}

export function bytesEqual(left: Uint8Array, right: Uint8Array): boolean {
  if (left.length !== right.length) {
    return false;
  }
  let difference = 0;
  for (let index = 0; index < left.length; index += 1) {
    difference |= (left[index] ?? 0) ^ (right[index] ?? 0);
  }
  return difference === 0;
}
