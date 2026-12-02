const textEncoder = new TextEncoder();

export type JsonValue =
  | null
  | boolean
  | number
  | string
  | JsonValue[]
  | { readonly [key: string]: JsonValue };

export type JsonObject = { readonly [key: string]: JsonValue };

export type CanonicalJsonErrorKind =
  | "invalid-json"
  | "duplicate-key"
  | "non-canonical-json"
  | "unsupported-value"
  | "invalid-unicode";

export class CanonicalJsonError extends Error {
  readonly kind: CanonicalJsonErrorKind;
  readonly path: string | undefined;

  constructor(kind: CanonicalJsonErrorKind, message: string, path?: string) {
    super(path === undefined ? message : `${message} at ${path}`);
    this.name = "CanonicalJsonError";
    this.kind = kind;
    this.path = path;
  }
}

function isPlainJsonObject(value: object): value is Record<string, unknown> {
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

export function hasValidUnicodeScalars(value: string): boolean {
  for (let index = 0; index < value.length; index += 1) {
    const code = value.charCodeAt(index);
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = value.charCodeAt(index + 1);
      if (next < 0xdc00 || next > 0xdfff) {
        return false;
      }
      index += 1;
    } else if (code >= 0xdc00 && code <= 0xdfff) {
      return false;
    }
  }
  return true;
}

export function compareUtf8Strings(left: string, right: string): number {
  const leftBytes = textEncoder.encode(left);
  const rightBytes = textEncoder.encode(right);
  const sharedLength = Math.min(leftBytes.length, rightBytes.length);
  for (let index = 0; index < sharedLength; index += 1) {
    const difference = (leftBytes[index] ?? 0) - (rightBytes[index] ?? 0);
    if (difference !== 0) {
      return difference;
    }
  }
  return leftBytes.length - rightBytes.length;
}

function canonicalString(value: string, path: string): string {
  if (!hasValidUnicodeScalars(value)) {
    throw new CanonicalJsonError(
      "invalid-unicode",
      "JSON strings must be Unicode scalar values without lone surrogates",
      path,
    );
  }
  return JSON.stringify(value);
}

function canonicalNumber(value: number, path: string): string {
  if (!Number.isFinite(value) || Object.is(value, -0)) {
    throw new CanonicalJsonError(
      "unsupported-value",
      "JSON numbers must be finite and must not be negative zero",
      path,
    );
  }
  if (Number.isInteger(value) && !Number.isSafeInteger(value)) {
    throw new CanonicalJsonError(
      "unsupported-value",
      "integer JSON numbers outside the exact IEEE-754 safe-integer range are not canonical control-plane values",
      path,
    );
  }
  return JSON.stringify(value);
}

export function canonicalJson(value: JsonValue): string {
  return writeCanonicalJson(value, "$", false);
}

function writeCanonicalJson(value: unknown, path: string, insideArray: boolean): string {
  if (value === null) {
    return "null";
  }
  if (typeof value === "boolean") {
    return value ? "true" : "false";
  }
  if (typeof value === "number") {
    return canonicalNumber(value, path);
  }
  if (typeof value === "string") {
    return canonicalString(value, path);
  }
  if (Array.isArray(value)) {
    const parts: string[] = [];
    for (let index = 0; index < value.length; index += 1) {
      if (!(index in value)) {
        throw new CanonicalJsonError("unsupported-value", "sparse arrays are not canonical JSON values", `${path}[${index}]`);
      }
      parts.push(writeCanonicalJson(value[index], `${path}[${index}]`, true));
    }
    return `[${parts.join(",")}]`;
  }
  if (typeof value === "object" && value !== null && isPlainJsonObject(value)) {
    const keys = Object.keys(value).sort(compareUtf8Strings);
    const parts: string[] = [];
    for (const key of keys) {
      const property = (value as Record<string, unknown>)[key];
      if (property === undefined) {
        throw new CanonicalJsonError(
          "unsupported-value",
          "undefined is not a JSON value; optional control-plane fields must be omitted",
          `${path}.${key}`,
        );
      }
      parts.push(`${canonicalString(key, `${path}<key>`)}:${writeCanonicalJson(property, `${path}.${key}`, false)}`);
    }
    return `{${parts.join(",")}}`;
  }
  throw new CanonicalJsonError(
    "unsupported-value",
    insideArray ? "unsupported array element type" : "unsupported JSON value type",
    path,
  );
}

class JsonParser {
  private position = 0;

  constructor(private readonly input: string) {}

  parse(): JsonValue {
    const value = this.parseValue("$");
    this.skipWhitespace();
    if (this.position !== this.input.length) {
      throw this.error("invalid-json", "unexpected trailing input");
    }
    return value;
  }

  private parseValue(path: string): JsonValue {
    this.skipWhitespace();
    const character = this.input[this.position];
    if (character === undefined) {
      throw this.error("invalid-json", "unexpected end of input");
    }
    if (character === "n") {
      this.literal("null");
      return null;
    }
    if (character === "t") {
      this.literal("true");
      return true;
    }
    if (character === "f") {
      this.literal("false");
      return false;
    }
    if (character === '"') {
      return this.parseString();
    }
    if (character === "[") {
      return this.parseArray(path);
    }
    if (character === "{") {
      return this.parseObject(path);
    }
    if (character === "-" || (character >= "0" && character <= "9")) {
      return this.parseNumber();
    }
    throw this.error("invalid-json", `unexpected character ${JSON.stringify(character)}`);
  }

  private parseObject(path: string): JsonObject {
    this.position += 1;
    const result: Record<string, JsonValue> = {};
    const seen = new Set<string>();
    this.skipWhitespace();
    if (this.input[this.position] === "}") {
      this.position += 1;
      return result;
    }
    for (;;) {
      this.skipWhitespace();
      if (this.input[this.position] !== '"') {
        throw this.error("invalid-json", "object keys must be strings");
      }
      const key = this.parseString();
      if (seen.has(key)) {
        throw this.error("duplicate-key", `duplicate object key ${JSON.stringify(key)}`, `${path}.${key}`);
      }
      seen.add(key);
      this.skipWhitespace();
      if (this.input[this.position] !== ":") {
        throw this.error("invalid-json", "expected ':' after object key");
      }
      this.position += 1;
      result[key] = this.parseValue(`${path}.${key}`);
      this.skipWhitespace();
      const next = this.input[this.position];
      if (next === "}") {
        this.position += 1;
        return result;
      }
      if (next !== ",") {
        throw this.error("invalid-json", "expected ',' or '}' in object");
      }
      this.position += 1;
    }
  }

  private parseArray(path: string): JsonValue[] {
    this.position += 1;
    const result: JsonValue[] = [];
    this.skipWhitespace();
    if (this.input[this.position] === "]") {
      this.position += 1;
      return result;
    }
    for (;;) {
      result.push(this.parseValue(`${path}[${result.length}]`));
      this.skipWhitespace();
      const next = this.input[this.position];
      if (next === "]") {
        this.position += 1;
        return result;
      }
      if (next !== ",") {
        throw this.error("invalid-json", "expected ',' or ']' in array");
      }
      this.position += 1;
    }
  }

  private parseString(): string {
    this.position += 1;
    let result = "";
    for (;;) {
      if (this.position >= this.input.length) {
        throw this.error("invalid-json", "unterminated string");
      }
      const character = this.input[this.position] ?? "";
      if (character === '"') {
        this.position += 1;
        if (!hasValidUnicodeScalars(result)) {
          throw this.error("invalid-unicode", "string contains a lone surrogate");
        }
        return result;
      }
      if (character === "\\") {
        result += this.parseEscape();
        continue;
      }
      const code = character.charCodeAt(0);
      if (code < 0x20) {
        throw this.error("invalid-json", "unescaped control character in string");
      }
      result += character;
      this.position += 1;
    }
  }

  private parseEscape(): string {
    this.position += 1;
    const escape = this.input[this.position];
    if (escape === undefined) {
      throw this.error("invalid-json", "unterminated escape sequence");
    }
    this.position += 1;
    switch (escape) {
      case '"':
        return '"';
      case "\\":
        return "\\";
      case "/":
        return "/";
      case "b":
        return "\b";
      case "f":
        return "\f";
      case "n":
        return "\n";
      case "r":
        return "\r";
      case "t":
        return "\t";
      case "u": {
        const first = this.parseHexCodeUnit();
        if (first >= 0xd800 && first <= 0xdbff) {
          if (this.input[this.position] === "\\" && this.input[this.position + 1] === "u") {
            this.position += 2;
            const second = this.parseHexCodeUnit();
            if (second >= 0xdc00 && second <= 0xdfff) {
              return String.fromCharCode(first, second);
            }
            throw this.error("invalid-unicode", "high surrogate is not followed by a low surrogate");
          }
          throw this.error("invalid-unicode", "high surrogate is not followed by a low surrogate escape");
        }
        if (first >= 0xdc00 && first <= 0xdfff) {
          throw this.error("invalid-unicode", "low surrogate appears without a preceding high surrogate");
        }
        return String.fromCharCode(first);
      }
      default:
        throw this.error("invalid-json", `invalid escape sequence \\${escape}`);
    }
  }

  private parseHexCodeUnit(): number {
    const hex = this.input.slice(this.position, this.position + 4);
    if (!/^[0-9A-Fa-f]{4}$/.test(hex)) {
      throw this.error("invalid-json", "invalid unicode escape");
    }
    this.position += 4;
    return Number.parseInt(hex, 16);
  }

  private parseNumber(): number {
    const start = this.position;
    if (this.input[this.position] === "-") {
      this.position += 1;
    }
    if (this.input[this.position] === "0") {
      this.position += 1;
    } else if ((this.input[this.position] ?? "") >= "1" && (this.input[this.position] ?? "") <= "9") {
      while ((this.input[this.position] ?? "") >= "0" && (this.input[this.position] ?? "") <= "9") {
        this.position += 1;
      }
    } else {
      throw this.error("invalid-json", "invalid number");
    }
    if (this.input[this.position] === ".") {
      this.position += 1;
      if (!/\d/.test(this.input[this.position] ?? "")) {
        throw this.error("invalid-json", "fractional part requires at least one digit");
      }
      while (/\d/.test(this.input[this.position] ?? "")) {
        this.position += 1;
      }
    }
    if (this.input[this.position] === "e" || this.input[this.position] === "E") {
      this.position += 1;
      if (this.input[this.position] === "+" || this.input[this.position] === "-") {
        this.position += 1;
      }
      if (!/\d/.test(this.input[this.position] ?? "")) {
        throw this.error("invalid-json", "exponent requires at least one digit");
      }
      while (/\d/.test(this.input[this.position] ?? "")) {
        this.position += 1;
      }
    }
    const lexical = this.input.slice(start, this.position);
    const value = Number(lexical);
    if (!Number.isFinite(value)) {
      throw this.error("unsupported-value", "number is outside finite IEEE-754 range");
    }
    return value;
  }

  private literal(value: "null" | "true" | "false"): void {
    if (!this.input.startsWith(value, this.position)) {
      throw this.error("invalid-json", `invalid literal; expected ${value}`);
    }
    this.position += value.length;
  }

  private skipWhitespace(): void {
    while (
      this.input[this.position] === " " ||
      this.input[this.position] === "\t" ||
      this.input[this.position] === "\n" ||
      this.input[this.position] === "\r"
    ) {
      this.position += 1;
    }
  }

  private error(kind: CanonicalJsonErrorKind, message: string, path?: string): CanonicalJsonError {
    return new CanonicalJsonError(kind, `${message} near input offset ${this.position}`, path);
  }
}

export function parseJsonWithDuplicateDetection(input: string): JsonValue {
  return new JsonParser(input).parse();
}

export function parseCanonicalJson(input: string): JsonValue {
  const parsed = parseJsonWithDuplicateDetection(input);
  const canonical = canonicalJson(parsed);
  if (canonical !== input) {
    throw new CanonicalJsonError(
      "non-canonical-json",
      "JSON input is valid but is not canonical: keys must be UTF-8 lexicographically sorted, whitespace must be absent, and numbers/strings must use canonical form",
    );
  }
  return parsed;
}

export function canonicalJsonBytes(value: JsonValue): Uint8Array {
  return textEncoder.encode(canonicalJson(value));
}

export function parseCanonicalJsonBytes(input: Uint8Array): JsonValue {
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let text: string;
  try {
    text = decoder.decode(input);
  } catch (error) {
    throw new CanonicalJsonError("invalid-json", "canonical JSON input is not well-formed UTF-8");
  }
  return parseCanonicalJson(text);
}
