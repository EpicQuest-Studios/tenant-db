import { createHash, createHmac } from "node:crypto";
import type { JsonObject } from "../core/canonical-json.js";
import {
  ObjectStoreBackendConflictError,
  type ObjectStoreBackend,
  type ObjectStoreBody,
  type ObjectStoreMultipartPart,
  type ObjectStoreMultipartUpload,
  type ObjectStoreObject,
  type ObjectStoreObjectVersion,
  type ObjectStorePutRequest,
  type ObjectStorePutResult,
} from "./object-artifact-transport.js";

export interface S3ObjectStoreBackendOptions {
  readonly endpoint: string;
  readonly region: string;
  readonly bucket: string;
  readonly accessKeyId: string;
  readonly secretAccessKey: string;
  readonly sessionToken?: string;
  /** Path-style is required by most MinIO/rustfs deployments; virtual-host style is supported when false. */
  readonly pathStyle?: boolean;
  readonly requestTimeoutMs?: number;
}

type Query = Readonly<Record<string, string | readonly string[] | undefined>>;

function sha256Hex(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex");
}

function hmac(key: Uint8Array | string, value: string): Uint8Array {
  return createHmac("sha256", key).update(value, "utf8").digest();
}

function awsEncode(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/g, (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`);
}

function encodeKey(key: string): string {
  return key.split("/").map(awsEncode).join("/");
}

function canonicalQuery(query: Query): string {
  const parts: string[] = [];
  for (const key of Object.keys(query).sort()) {
    const raw = query[key];
    const values = raw === undefined ? [""] : Array.isArray(raw) ? [...raw] : [raw];
    values.sort();
    for (const value of values) parts.push(`${awsEncode(key)}=${awsEncode(value)}`);
  }
  return parts.join("&");
}

function xmlDecode(value: string): string {
  return value
    .replaceAll("&lt;", "<")
    .replaceAll("&gt;", ">")
    .replaceAll("&quot;", '"')
    .replaceAll("&#39;", "'")
    .replaceAll("&apos;", "'")
    .replaceAll("&amp;", "&");
}

function xmlElements(xml: string, tag: string): string[] {
  const pattern = new RegExp(`<${tag}(?:\\s[^>]*)?>([\\s\\S]*?)<\\/${tag}>`, "g");
  return [...xml.matchAll(pattern)].map((match) => match[1] ?? "");
}

function xmlText(xml: string, tag: string): string | undefined {
  const first = xmlElements(xml, tag)[0];
  return first === undefined ? undefined : xmlDecode(first.replace(/<[^>]+>/g, ""));
}

function parseS3Time(value: string | undefined): number {
  const parsed = value === undefined ? Number.NaN : Date.parse(value);
  return Number.isFinite(parsed) ? parsed : 0;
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

async function* responseBytes(response: Response): AsyncIterable<Uint8Array> {
  if (response.body === null) return;
  const stream = response.body as unknown as AsyncIterable<Uint8Array>;
  for await (const chunk of stream) {
    yield chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk as ArrayBufferLike);
  }
}

function headerVersion(headers: Headers): string {
  return headers.get("x-amz-version-id") ?? "null";
}

function metadataHeaders(metadata: JsonObject | undefined): Record<string, string> {
  const headers: Record<string, string> = {};
  if (metadata === undefined) return headers;
  for (const [key, value] of Object.entries(metadata)) {
    if (!/^[A-Za-z0-9-]+$/.test(key) || typeof value !== "string") continue;
    headers[`x-amz-meta-${key.toLowerCase()}`] = value;
  }
  return headers;
}

/**
 * Dependency-free SigV4 S3-compatible object backend. It implements the narrow
 * versioned/multipart boundary used by tenant-db with Node fetch and crypto;
 * credentials are supplied by deployment secret injection and are never placed
 * in artifact locators.
 */
export class S3ObjectStoreBackend implements ObjectStoreBackend {
  readonly name: string;
  private readonly endpoint: URL;
  private readonly pathStyle: boolean;
  private readonly timeoutMs: number;

  constructor(private readonly options: S3ObjectStoreBackendOptions) {
    if (options.endpoint.length === 0 || options.region.length === 0 || options.bucket.length === 0 || options.accessKeyId.length === 0 || options.secretAccessKey.length === 0) {
      throw new TypeError("s3 endpoint, region, bucket, and credentials are required");
    }
    this.endpoint = new URL(options.endpoint);
    if (this.endpoint.protocol !== "https:" && this.endpoint.protocol !== "http:") throw new TypeError("s3 endpoint must use http(s)");
    this.pathStyle = options.pathStyle ?? true;
    this.timeoutMs = options.requestTimeoutMs ?? 60_000;
    this.name = `s3:${options.bucket}`;
  }

  private objectUrl(key: string, query: Query): { readonly url: string; readonly canonicalUri: string; readonly canonicalQuery: string; readonly host: string } {
    const basePath = this.endpoint.pathname.replace(/\/+$/g, "");
    const encodedKey = encodeKey(key);
    let host = this.endpoint.host;
    let path: string;
    if (this.pathStyle) {
      path = `${basePath}/${awsEncode(this.options.bucket)}${key.length === 0 ? "" : `/${encodedKey}`}`;
    } else {
      host = `${this.options.bucket}.${host}`;
      path = `${basePath}${key.length === 0 ? "/" : `/${encodedKey}`}`;
    }
    if (!path.startsWith("/")) path = `/${path}`;
    const canonical = canonicalQuery(query);
    const protocol = this.endpoint.protocol;
    const url = `${protocol}//${host}${path}${canonical.length === 0 ? "" : `?${canonical}`}`;
    return { url, canonicalUri: path, canonicalQuery: canonical, host };
  }

  private sign(method: string, target: ReturnType<S3ObjectStoreBackend["objectUrl"]>, payloadHash: string, now: Date, extraHeaders: Record<string, string>): Record<string, string> {
    const amzDate = now.toISOString().replace(/[-:]/g, "").replace(/\.\d{3}Z$/, "Z");
    const date = amzDate.slice(0, 8);
    const headersToSign = new Map<string, string>([
      ["host", target.host],
      ["x-amz-content-sha256", payloadHash],
      ["x-amz-date", amzDate],
    ]);
    if (this.options.sessionToken !== undefined) headersToSign.set("x-amz-security-token", this.options.sessionToken);
    for (const [name, value] of Object.entries(extraHeaders)) {
      const lowerName = name.toLowerCase();
      if (lowerName !== "authorization") headersToSign.set(lowerName, value.trim().replace(/\s+/g, " "));
    }
    const signedHeaderNames = [...headersToSign.keys()].sort();
    const canonicalHeaders = signedHeaderNames.map((name) => `${name}:${headersToSign.get(name)}\n`).join("");
    const signedHeaders = signedHeaderNames.join(";");
    const canonicalRequest = [method, target.canonicalUri, target.canonicalQuery, canonicalHeaders, signedHeaders, payloadHash].join("\n");
    const scope = `${date}/${this.options.region}/s3/aws4_request`;
    const stringToSign = `AWS4-HMAC-SHA256\n${amzDate}\n${scope}\n${sha256Hex(new TextEncoder().encode(canonicalRequest))}`;
    const kDate = hmac(`AWS4${this.options.secretAccessKey}`, date);
    const kRegion = hmac(kDate, this.options.region);
    const kService = hmac(kRegion, "s3");
    const kSigning = hmac(kService, "aws4_request");
    const signature = createHmac("sha256", kSigning).update(stringToSign, "utf8").digest("hex");
    const headers: Record<string, string> = {
      "x-amz-date": amzDate,
      "x-amz-content-sha256": payloadHash,
      authorization: `AWS4-HMAC-SHA256 Credential=${this.options.accessKeyId}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`,
    };
    if (this.options.sessionToken !== undefined) headers["x-amz-security-token"] = this.options.sessionToken;
    return headers;
  }

  private async request(method: string, key: string, query: Query, body: Uint8Array, headers: Record<string, string> = {}, stream = false): Promise<Response> {
    const target = this.objectUrl(key, query);
    const signed = this.sign(method, target, sha256Hex(body), new Date(), headers);
    const response = await fetch(target.url, {
      method,
      headers: { ...signed, ...headers },
      ...(method === "GET" || method === "HEAD" ? {} : { body }),
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (!response.ok) {
      const text = await response.text().catch(() => "");
      if (response.status === 404) {
        const error = new Error(`s3 object not found: ${key}`);
        error.name = "S3NotFoundError";
        (error as { code?: string }).code = "not-found";
        throw error;
      }
      if (response.status === 412 || response.status === 409) throw new ObjectStoreBackendConflictError(`s3 conditional request conflict for ${key}: ${response.status}`);
      throw new Error(`s3 ${method} ${key} failed with status ${response.status}: ${text.slice(0, 512)}`);
    }
    void stream;
    return response;
  }

  private async headObject(key: string, versionId?: string): Promise<{ readonly versionId: string; readonly byteLength: bigint; readonly etag?: string } | undefined> {
    try {
      const response = await this.request("HEAD", key, versionId === undefined || versionId === "null" ? {} : { versionId }, new Uint8Array(0));
      const length = Number(response.headers.get("content-length") ?? "0");
      const etag = response.headers.get("etag")?.replaceAll('"', "");
      return { versionId: headerVersion(response.headers), byteLength: BigInt(Number.isFinite(length) ? length : 0), ...(etag === undefined ? {} : { etag }) };
    } catch (error) {
      if ((error as { code?: unknown }).code === "not-found") return undefined;
      throw error;
    }
  }

  async putObject(request: ObjectStorePutRequest): Promise<ObjectStorePutResult> {
    const body = await collectBody(request.body);
    if (request.ifNoneMatch === "*" && await this.headObject(request.key) !== undefined) throw new ObjectStoreBackendConflictError(`object already exists: ${request.key}`);
    const headers: Record<string, string> = { ...metadataHeaders(request.metadata) };
    if (request.contentType !== undefined) headers["content-type"] = request.contentType;
    if (request.ifNoneMatch === "*") headers["if-none-match"] = "*";
    const response = await this.request("PUT", request.key, {}, body, headers);
    const etag = response.headers.get("etag")?.replaceAll('"', "") ?? sha256Hex(body);
    return { key: request.key, versionId: headerVersion(response.headers), etag, byteLength: BigInt(body.length) };
  }

  async copyObject(sourceKey: string, targetKey: string, options: { readonly sourceVersionId?: string; readonly ifNoneMatch?: "*" } = {}): Promise<ObjectStorePutResult> {
    if (options.ifNoneMatch === "*" && await this.headObject(targetKey) !== undefined) throw new ObjectStoreBackendConflictError(`target object already exists: ${targetKey}`);
    const encodedSource = `/${awsEncode(this.options.bucket)}/${encodeKey(sourceKey)}${options.sourceVersionId === undefined || options.sourceVersionId === "null" ? "" : `?versionId=${awsEncode(options.sourceVersionId)}`}`;
    const response = await this.request("PUT", targetKey, {}, new Uint8Array(0), { "x-amz-copy-source": encodedSource });
    const head = await this.headObject(targetKey);
    if (head !== undefined) {
      return { key: targetKey, versionId: head.versionId, etag: head.etag ?? "", byteLength: head.byteLength };
    }
    return { key: targetKey, versionId: headerVersion(response.headers), etag: "", byteLength: 0n };
  }

  async getObject(key: string, versionId?: string): Promise<ObjectStoreObject | undefined> {
    let response: Response;
    try {
      response = await this.request("GET", key, versionId === undefined ? {} : { versionId }, new Uint8Array(0), {}, true);
    } catch (error) {
      if ((error as { code?: unknown }).code === "not-found") return undefined;
      throw error;
    }
    const length = Number(response.headers.get("content-length") ?? "0");
    const etag = response.headers.get("etag")?.replaceAll('"', "") ?? "";
    return {
      key,
      versionId: headerVersion(response.headers),
      etag,
      byteLength: BigInt(Number.isFinite(length) ? length : 0),
      body: responseBytes(response),
    };
  }

  async listObjectVersions(prefix = ""): Promise<readonly ObjectStoreObjectVersion[]> {
    const out: ObjectStoreObjectVersion[] = [];
    let keyMarker: string | undefined;
    let versionMarker: string | undefined;
    for (;;) {
      const response = await this.request("GET", "", {
        versions: "", prefix,
        ...(keyMarker === undefined ? {} : { "key-marker": keyMarker }),
        ...(versionMarker === undefined ? {} : { "version-id-marker": versionMarker }),
      }, new Uint8Array(0));
      const xml = await response.text();
      for (const element of xmlElements(xml, "Version")) {
        out.push({
          key: xmlText(element, "Key") ?? "", versionId: xmlText(element, "VersionId") ?? "null",
          ...(xmlText(element, "ETag") === undefined ? {} : { etag: xmlText(element, "ETag")!.replaceAll('"', "") }),
          ...(xmlText(element, "Size") === undefined ? {} : { byteLength: BigInt(Number(xmlText(element, "Size") ?? "0")) }),
          deleteMarker: false, lastModifiedMs: parseS3Time(xmlText(element, "LastModified")),
        });
      }
      for (const element of xmlElements(xml, "DeleteMarker")) {
        out.push({ key: xmlText(element, "Key") ?? "", versionId: xmlText(element, "VersionId") ?? "null", deleteMarker: true, lastModifiedMs: parseS3Time(xmlText(element, "LastModified")) });
      }
      if ((xmlText(xml, "IsTruncated") ?? "false") !== "true") return out;
      keyMarker = xmlText(xml, "NextKeyMarker");
      versionMarker = xmlText(xml, "NextVersionIdMarker");
      if (keyMarker === undefined || keyMarker.length === 0) throw new Error("s3 version listing is truncated without a next key marker");
    }
  }

  async deleteObject(key: string, versionId?: string): Promise<void> {
    await this.request("DELETE", key, versionId === undefined || versionId === "null" ? {} : { versionId }, new Uint8Array(0));
  }

  async createMultipartUpload(key: string, options: { readonly metadata?: JsonObject; readonly ifNoneMatch?: "*" } = {}): Promise<ObjectStoreMultipartUpload> {
    if (options.ifNoneMatch === "*" && await this.headObject(key) !== undefined) throw new ObjectStoreBackendConflictError(`object already exists: ${key}`);
    const response = await this.request("POST", key, { uploads: "" }, new Uint8Array(0), metadataHeaders(options.metadata));
    const xml = await response.text();
    const uploadId = xmlText(xml, "UploadId");
    if (uploadId === undefined || uploadId.length === 0) throw new Error("s3 multipart initiation did not return UploadId");
    return { key, uploadId, createdAtMs: Date.now(), ...(options.metadata === undefined ? {} : { metadata: options.metadata }) };
  }

  async uploadPart(key: string, uploadId: string, partNumber: number, body: ObjectStoreBody): Promise<ObjectStoreMultipartPart> {
    const bytes = await collectBody(body);
    const response = await this.request("PUT", key, { partNumber: String(partNumber), uploadId }, bytes);
    const etag = response.headers.get("etag")?.replaceAll('"', "") ?? sha256Hex(bytes);
    return { partNumber, etag, byteLength: BigInt(bytes.length) };
  }

  async completeMultipartUpload(key: string, uploadId: string, parts: readonly ObjectStoreMultipartPart[]): Promise<ObjectStorePutResult> {
    const xml = `<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">${parts.map((part) => `<Part><PartNumber>${part.partNumber}</PartNumber><ETag>&quot;${part.etag}&quot;</ETag></Part>`).join("")}</CompleteMultipartUpload>`;
    const response = await this.request("POST", key, { uploadId }, new TextEncoder().encode(xml), { "content-type": "application/xml" });
    const head = await this.headObject(key);
    if (head !== undefined) return { key, versionId: head.versionId, etag: head.etag ?? "", byteLength: head.byteLength };
    return { key, versionId: headerVersion(response.headers), etag: "", byteLength: parts.reduce((sum, part) => sum + part.byteLength, 0n) };
  }

  async abortMultipartUpload(key: string, uploadId: string): Promise<void> {
    await this.request("DELETE", key, { uploadId }, new Uint8Array(0));
  }

  async listMultipartUploads(prefix = ""): Promise<readonly ObjectStoreMultipartUpload[]> {
    const out: ObjectStoreMultipartUpload[] = [];
    let keyMarker: string | undefined;
    let uploadMarker: string | undefined;
    for (;;) {
      const response = await this.request("GET", "", {
        uploads: "", prefix,
        ...(keyMarker === undefined ? {} : { "key-marker": keyMarker }),
        ...(uploadMarker === undefined ? {} : { "upload-id-marker": uploadMarker }),
      }, new Uint8Array(0));
      const xml = await response.text();
      for (const element of xmlElements(xml, "Upload")) {
        const key = xmlText(element, "Key");
        const uploadId = xmlText(element, "UploadId");
        if (key !== undefined && uploadId !== undefined) out.push({ key, uploadId, createdAtMs: parseS3Time(xmlText(element, "Initiated")) });
      }
      if ((xmlText(xml, "IsTruncated") ?? "false") !== "true") return out;
      keyMarker = xmlText(xml, "NextKeyMarker");
      uploadMarker = xmlText(xml, "NextUploadIdMarker");
      if (keyMarker === undefined || keyMarker.length === 0) throw new Error("s3 multipart listing is truncated without a next key marker");
    }
  }
}

/** Convenience constructor matching the naming style of the other portable backends. */
export function createS3ObjectStoreBackend(options: S3ObjectStoreBackendOptions): S3ObjectStoreBackend {
  return new S3ObjectStoreBackend(options);
}
