import { createHash, createHmac, pbkdf2Sync, randomBytes, timingSafeEqual } from "node:crypto";
import { createServer, createConnection, type Server, type Socket } from "node:net";

export type PostgresWirePoolerMode = "session" | "transaction";

interface WireFrame {
  readonly type: string;
  readonly payload: Buffer;
  readonly raw: Buffer;
}

class PostgresWireStream {
  private buffered = Buffer.alloc(0);
  private requests: {
    byteLength: number;
    parse: (bytes: Buffer) => unknown;
    resolve: (value: unknown) => void;
    reject: (error: Error) => void;
  }[] = [];
  private failure: Error | undefined;

  constructor(readonly socket: Socket) {
    socket.on("data", (chunk: Buffer) => {
      this.buffered = Buffer.concat([this.buffered, chunk]);
      this.drain();
    });
    socket.on("error", (error) => this.fail(error));
    socket.on("close", () => this.fail(new Error("PostgreSQL wire socket closed")));
  }

  private fail(error: Error): void {
    if (this.failure !== undefined) return;
    this.failure = error;
    for (const request of this.requests.splice(0)) request.reject(error);
  }

  private drain(): void {
    while (this.failure === undefined && this.requests.length !== 0) {
      const request = this.requests[0]!;
      if (this.buffered.length < request.byteLength) return;
      const bytes = this.buffered.subarray(0, request.byteLength);
      this.buffered = this.buffered.subarray(request.byteLength);
      this.requests.shift();
      try {
        request.resolve(request.parse(bytes));
      } catch (error) {
        request.reject(error instanceof Error ? error : new Error(String(error)));
      }
    }
  }

  private readExactly<T>(byteLength: number, parse: (bytes: Buffer) => T): Promise<T> {
    if (this.failure !== undefined) return Promise.reject(this.failure);
    return new Promise<T>((resolve, reject) => {
      this.requests.push({
        byteLength,
        parse: parse as (bytes: Buffer) => unknown,
        resolve: resolve as (value: unknown) => void,
        reject,
      });
      this.drain();
    });
  }

  async readStartupBody(): Promise<Buffer> {
    const prefix = await this.readExactly(4, (bytes) => bytes.readUInt32BE(0));
    if (prefix < 8 || prefix > 16 * 1024) throw new Error(`invalid PostgreSQL startup packet length ${prefix}`);
    return await this.readExactly(prefix - 4, (bytes) => Buffer.from(bytes));
  }

  async readFrame(): Promise<WireFrame> {
    const header = await this.readExactly(5, (bytes) => Buffer.from(bytes));
    const byteLength = header.readUInt32BE(1);
    if (byteLength < 4 || byteLength > 64 * 1024 * 1024) throw new Error(`invalid PostgreSQL frame length ${byteLength}`);
    const payload = await this.readExactly(byteLength - 4, (bytes) => Buffer.from(bytes));
    return { type: String.fromCharCode(header[0]!), payload, raw: Buffer.concat([header, payload]) };
  }
}

function int32(value: number): Buffer {
  const bytes = Buffer.alloc(4);
  bytes.writeInt32BE(value, 0);
  return bytes;
}

function uint32(value: number): Buffer {
  const bytes = Buffer.alloc(4);
  bytes.writeUInt32BE(value >>> 0, 0);
  return bytes;
}

function cstring(value: string): Buffer {
  return Buffer.concat([Buffer.from(value, "utf8"), Buffer.from([0])]);
}

function readCstring(bytes: Buffer, offset: number): [string, number] {
  const end = bytes.indexOf(0, offset);
  if (end < 0) throw new Error("unterminated PostgreSQL protocol string");
  return [bytes.subarray(offset, end).toString("utf8"), end + 1];
}

function frameBytes(type: string, payload: Buffer): Buffer {
  return Buffer.concat([Buffer.from(type, "latin1"), int32(payload.length + 4), payload]);
}

function startupBytes(parameters: Readonly<Record<string, string>>): Buffer {
  const parts: Buffer[] = [int32(196608)];
  for (const [key, value] of Object.entries(parameters)) parts.push(cstring(key), cstring(value));
  parts.push(Buffer.from([0]));
  const body = Buffer.concat(parts);
  return Buffer.concat([int32(body.length + 4), body]);
}

function simpleQueryFrame(sql: string): Buffer {
  return frameBytes("Q", cstring(sql));
}

function errorText(payload: Buffer): string {
  const fields: string[] = [];
  let offset = 0;
  while (offset < payload.length && payload[offset] !== 0) {
    const code = String.fromCharCode(payload[offset]!);
    const [value, next] = readCstring(payload, offset + 1);
    fields.push(`${code}=${value}`);
    offset = next;
  }
  return fields.join(" ");
}

function parseKeyValues(body: Buffer): Record<string, string> {
  const values: Record<string, string> = {};
  let offset = 4;
  while (offset < body.length && body[offset] !== 0) {
    const [key, valueOffset] = readCstring(body, offset);
    const [value, next] = readCstring(body, valueOffset);
    values[key] = value;
    offset = next;
  }
  return values;
}

function hmacSha256(key: Buffer, text: string): Buffer {
  return createHmac("sha256", key).update(text, "utf8").digest();
}

function xorBytes(left: Buffer, right: Buffer): Buffer {
  const out = Buffer.alloc(left.length);
  for (let index = 0; index < left.length; index += 1) out[index] = left[index]! ^ right[index]!;
  return out;
}

function parseScramAttributes(text: string): Map<string, string> {
  const attributes = new Map<string, string>();
  for (const part of text.split(",")) {
    const separator = part.indexOf("=");
    if (separator > 0) attributes.set(part.slice(0, separator), part.slice(separator + 1));
  }
  return attributes;
}

class ScramSha256Client {
  private readonly clientNonce = randomBytes(18).toString("base64");
  private readonly clientFirstBare: string;
  private authMessage = "";
  private saltedPassword: Buffer | undefined;

  constructor(private readonly password: string) {
    this.clientFirstBare = `n=,r=${this.clientNonce}`;
  }

  initialResponse(): Buffer {
    return Buffer.from(`n,,${this.clientFirstBare}`, "utf8");
  }

  finalResponse(serverFirst: string): Buffer {
    const attributes = parseScramAttributes(serverFirst);
    const nonce = attributes.get("r") ?? "";
    const saltText = attributes.get("s") ?? "";
    const iterations = Number(attributes.get("i") ?? "0");
    if (!nonce.startsWith(this.clientNonce) || saltText.length === 0 || !Number.isSafeInteger(iterations) || iterations <= 0) {
      throw new Error("malformed PostgreSQL SCRAM server-first message");
    }
    const salt = Buffer.from(saltText, "base64");
    this.saltedPassword = pbkdf2Sync(this.password, salt, iterations, 32, "sha256");
    const clientFinalWithoutProof = `c=biws,r=${nonce}`;
    this.authMessage = `${this.clientFirstBare},${serverFirst},${clientFinalWithoutProof}`;
    const clientKey = hmacSha256(this.saltedPassword, "Client Key");
    const storedKey = createHash("sha256").update(clientKey).digest();
    const clientSignature = hmacSha256(storedKey, this.authMessage);
    const proof = xorBytes(clientKey, clientSignature);
    return Buffer.from(`${clientFinalWithoutProof},p=${proof.toString("base64")}`, "utf8");
  }

  verifyFinal(serverFinal: string): void {
    if (this.saltedPassword === undefined || this.authMessage.length === 0) throw new Error("PostgreSQL SCRAM final arrived before continuation");
    const serverSignatureText = parseScramAttributes(serverFinal).get("v") ?? "";
    const serverKey = hmacSha256(this.saltedPassword, "Server Key");
    const expected = hmacSha256(serverKey, this.authMessage);
    const actual = Buffer.from(serverSignatureText, "base64");
    if (actual.length !== expected.length || !timingSafeEqual(actual, expected)) throw new Error("PostgreSQL SCRAM server signature mismatch");
  }
}

interface BackendHandshake {
  readonly stream: PostgresWireStream;
  readonly parameterStatuses: Readonly<Record<string, string>>;
  readonly pid: number;
  readonly secretKey: number;
  readonly txStatus: string;
}

async function connectSocket(host: string, port: number): Promise<Socket> {
  const socket = createConnection({ host, port });
  await new Promise<void>((resolve, reject) => {
    socket.once("connect", () => resolve());
    socket.once("error", (error) => reject(error));
  });
  socket.setNoDelay(true);
  return socket;
}

function md5Hex(text: string | Buffer): string {
  return createHash("md5").update(text).digest("hex");
}

async function connectPostgresWireBackend(upstreamUrl: string, applicationName: string): Promise<BackendHandshake> {
  const url = new URL(upstreamUrl);
  const host = url.hostname.replace(/^\[(.*)\]$/, "$1");
  const port = Number(url.port || 5432);
  const user = decodeURIComponent(url.username);
  const password = decodeURIComponent(url.password);
  const database = decodeURIComponent(url.pathname.replace(/^\//, ""));
  if (user.length === 0 || database.length === 0) throw new Error("PostgreSQL wire pooler upstream URL requires user and database");
  const socket = await connectSocket(host, port);
  const stream = new PostgresWireStream(socket);
  try {
    socket.write(startupBytes({ user, database, application_name: applicationName, client_encoding: "UTF8" }));
    const parameterStatuses: Record<string, string> = {};
    let pid = 0;
    let secretKey = 0;
    let scram: ScramSha256Client | undefined;
    for (;;) {
      const frame = await stream.readFrame();
      if (frame.type === "E") throw new Error(`PostgreSQL backend authentication failed: ${errorText(frame.payload)}`);
      if (frame.type === "N") continue;
      if (frame.type === "S") {
        const [name, valueOffset] = readCstring(frame.payload, 0);
        const [value] = readCstring(frame.payload, valueOffset);
        parameterStatuses[name] = value;
        continue;
      }
      if (frame.type === "K") {
        pid = frame.payload.readUInt32BE(0);
        secretKey = frame.payload.readUInt32BE(4);
        continue;
      }
      if (frame.type === "Z") return { stream, parameterStatuses, pid, secretKey, txStatus: String.fromCharCode(frame.payload[0]!) };
      if (frame.type !== "R") throw new Error(`unexpected PostgreSQL backend startup frame ${frame.type}`);
      const authenticationCode = frame.payload.readUInt32BE(0);
      if (authenticationCode === 0) continue;
      if (authenticationCode === 3) {
        if (password.length === 0) throw new Error("PostgreSQL backend requires a cleartext password");
        stream.socket.write(frameBytes("p", cstring(password)));
        continue;
      }
      if (authenticationCode === 5) {
        if (password.length === 0) throw new Error("PostgreSQL backend requires an MD5 password");
        const inner = md5Hex(password + user);
        const outer = md5Hex(Buffer.concat([Buffer.from(inner, "utf8"), frame.payload.subarray(4, 8)]));
        stream.socket.write(frameBytes("p", cstring(`md5${outer}`)));
        continue;
      }
      if (authenticationCode === 10) {
        const mechanisms = frame.payload.subarray(4).toString("utf8").split("\0").filter((entry) => entry.length !== 0);
        if (!mechanisms.includes("SCRAM-SHA-256")) throw new Error("PostgreSQL backend does not offer SCRAM-SHA-256");
        if (password.length === 0) throw new Error("PostgreSQL backend requires a SCRAM password");
        scram = new ScramSha256Client(password);
        const initial = scram.initialResponse();
        stream.socket.write(frameBytes("p", Buffer.concat([cstring("SCRAM-SHA-256"), int32(initial.length), initial])));
        continue;
      }
      if (authenticationCode === 11) {
        if (scram === undefined) throw new Error("PostgreSQL SCRAM continuation without initial response");
        stream.socket.write(frameBytes("p", scram.finalResponse(frame.payload.subarray(4).toString("utf8"))));
        continue;
      }
      if (authenticationCode === 12) {
        if (scram === undefined) throw new Error("PostgreSQL SCRAM final without initial response");
        scram.verifyFinal(frame.payload.subarray(4).toString("utf8"));
        continue;
      }
      throw new Error(`unsupported PostgreSQL backend authentication code ${authenticationCode}`);
    }
  } catch (error) {
    socket.destroy();
    throw error;
  }
}


export interface PostgresWireProbeClient {
  readonly stream: PostgresWireStream;
}

function parseRowDescription(payload: Buffer): string[] {
  const count = payload.readUInt16BE(0);
  let offset = 2;
  const names: string[] = [];
  for (let index = 0; index < count; index += 1) {
    const [name, next] = readCstring(payload, offset);
    names.push(name);
    offset = next + 18;
  }
  return names;
}

function parseDataRow(payload: Buffer, fields: readonly string[]): Record<string, string | null> {
  const count = payload.readUInt16BE(0);
  let offset = 2;
  const row: Record<string, string | null> = {};
  for (let index = 0; index < count; index += 1) {
    const byteLength = payload.readInt32BE(offset);
    offset += 4;
    const name = fields[index] ?? `column_${index}`;
    if (byteLength < 0) {
      row[name] = null;
    } else {
      row[name] = payload.subarray(offset, offset + byteLength).toString("utf8");
      offset += byteLength;
    }
  }
  return row;
}

export async function connectPostgresWireProbe(url: string): Promise<PostgresWireProbeClient> {
  const handshake = await connectPostgresWireBackend(url, "tenantdb-wire-pooler-probe");
  return { stream: handshake.stream };
}

export async function queryPostgresWireProbe(client: PostgresWireProbeClient, sql: string): Promise<Record<string, string | null>[]> {
  client.stream.socket.write(simpleQueryFrame(sql));
  let fields: string[] = [];
  const rows: Record<string, string | null>[] = [];
  for (;;) {
    const frame = await client.stream.readFrame();
    if (frame.type === "T") fields = parseRowDescription(frame.payload);
    else if (frame.type === "D") rows.push(parseDataRow(frame.payload, fields));
    else if (frame.type === "E") throw new Error(`PostgreSQL wire probe query failed: ${errorText(frame.payload)}`);
    else if (frame.type === "Z") return rows;
  }
}

export async function closePostgresWireProbe(client: PostgresWireProbeClient): Promise<void> {
  client.stream.socket.destroy();
  await Promise.resolve();
}

interface PoolerClient {
  readonly id: number;
  readonly socket: Socket;
  backend: PoolerBackend | undefined;
  closed: boolean;
}

export interface PostgresWirePoolerMetrics {
  readonly backendConnectionsCreated: number;
  readonly transactionBoundaryReleases: number;
  readonly multiplexingAssignments: number;
}

class PoolerBackend {
  owner: PoolerClient | undefined;
  inflightUnits = 0;
  txStatus: string;
  lastOwnerId: number | undefined;
  private destroyed = false;
  private resetResolve: ((clean: boolean) => void) | undefined;
  private resetFinished = false;

  constructor(
    private readonly pooler: PostgresWirePooler,
    readonly stream: PostgresWireStream,
    readonly pid: number,
    readonly secretKey: number,
    readonly parameterStatuses: Readonly<Record<string, string>>,
    initialTxStatus: string,
  ) {
    this.txStatus = initialTxStatus;
  }

  start(): void {
    void this.pump();
  }

  writeRaw(raw: Buffer): void {
    if (!this.destroyed) this.stream.socket.write(raw);
  }

  isDestroyed(): boolean {
    return this.destroyed;
  }

  markDestroyed(): void {
    if (this.destroyed) return;
    this.destroyed = true;
    this.finishReset(false);
    this.stream.socket.destroy();
  }

  beginReset(): Promise<boolean> {
    if (this.destroyed || this.txStatus !== "I" || this.inflightUnits !== 0 || this.owner !== undefined) return Promise.resolve(false);
    if (this.resetResolve !== undefined) return new Promise((resolve) => {
      const prior = this.resetResolve!;
      this.resetResolve = (clean) => { prior(clean); resolve(clean); };
    });
    const promise = new Promise<boolean>((resolve) => {
      this.resetResolve = resolve;
    });
    this.resetFinished = false;
    this.stream.socket.write(simpleQueryFrame("DISCARD ALL"));
    return promise;
  }

  private finishReset(clean: boolean): void {
    if (this.resetFinished) return;
    this.resetFinished = true;
    const resolve = this.resetResolve;
    this.resetResolve = undefined;
    resolve?.(clean);
  }

  private async pump(): Promise<void> {
    try {
      while (!this.destroyed) {
        const frame = await this.stream.readFrame();
        if (this.resetResolve !== undefined) {
          if (frame.type === "E") this.finishReset(false);
          else if (frame.type === "Z") this.finishReset(String.fromCharCode(frame.payload[0]!) === "I");
          continue;
        }
        const owner = this.owner;
        if (owner !== undefined && !owner.socket.destroyed) owner.socket.write(frame.raw);
        if (frame.type === "Z") {
          this.txStatus = String.fromCharCode(frame.payload[0]!);
          if (this.inflightUnits > 0) this.inflightUnits -= 1;
          if (owner !== undefined && this.pooler.mode === "transaction" && this.inflightUnits === 0 && this.txStatus === "I") {
            owner.backend = undefined;
            this.owner = undefined;
            this.pooler.releaseAtTransactionBoundary(this);
          }
        }
      }
    } catch {
      this.pooler.destroyBackend(this);
    }
  }
}

export class PostgresWirePooler {
  private server: Server | undefined;
  private port = 0;
  private readonly clients = new Set<PoolerClient>();
  private readonly backends = new Set<PoolerBackend>();
  private readonly idleBackends: PoolerBackend[] = [];
  private readonly waiters: (() => void)[] = [];
  private backendCount = 0;
  private clientSequence = 0;
  private closed = false;
  private firstParameterStatuses: Readonly<Record<string, string>> = {};
  private firstKey = { pid: 0, secretKey: 0 };
  private readonly metricValues = { backendConnectionsCreated: 0, transactionBoundaryReleases: 0, multiplexingAssignments: 0 };

  private constructor(
    private readonly upstreamUrl: string,
    readonly mode: PostgresWirePoolerMode,
    private readonly maxBackendConnections: number,
  ) {}

  static async start(options: { upstreamUrl: string; mode: PostgresWirePoolerMode; maxBackendConnections?: number }): Promise<PostgresWirePooler> {
    const pooler = new PostgresWirePooler(options.upstreamUrl, options.mode, Math.max(1, options.maxBackendConnections ?? 2));
    await pooler.start();
    return pooler;
  }

  metrics(): PostgresWirePoolerMetrics {
    return { ...this.metricValues };
  }

  clientUrl(): string {
    const url = new URL(this.upstreamUrl);
    url.hostname = "127.0.0.1";
    url.port = String(this.port);
    return url.toString();
  }

  private async start(): Promise<void> {
    const first = await this.connectBackend();
    this.firstParameterStatuses = first.parameterStatuses;
    this.firstKey = { pid: first.pid, secretKey: first.secretKey };
    this.idleBackends.push(first);
    this.server = createServer((socket) => {
      void this.handleClient(socket).catch(() => socket.destroy());
    });
    await new Promise<void>((resolve, reject) => {
      this.server!.once("error", reject);
      this.server!.listen(0, "127.0.0.1", () => resolve());
    });
    const address = this.server.address();
    if (address === null || typeof address === "string") throw new Error("PostgreSQL wire pooler did not bind a TCP port");
    this.port = address.port;
  }

  private async connectBackend(): Promise<PoolerBackend> {
    this.backendCount += 1;
    try {
      const handshake = await connectPostgresWireBackend(this.upstreamUrl, `tenantdb-wire-pooler-${this.mode}`);
      const backend = new PoolerBackend(this, handshake.stream, handshake.pid, handshake.secretKey, handshake.parameterStatuses, handshake.txStatus);
      this.backends.add(backend);
      this.metricValues.backendConnectionsCreated += 1;
      backend.start();
      return backend;
    } catch (error) {
      this.backendCount -= 1;
      this.notifyWaiter();
      throw error;
    }
  }

  private notifyWaiter(): void {
    const waiter = this.waiters.shift();
    waiter?.();
  }

  private attach(client: PoolerClient, backend: PoolerBackend): PoolerBackend {
    backend.owner = client;
    client.backend = backend;
    if (backend.lastOwnerId !== undefined && backend.lastOwnerId !== client.id) this.metricValues.multiplexingAssignments += 1;
    backend.lastOwnerId = client.id;
    return backend;
  }

  private async acquire(client: PoolerClient): Promise<PoolerBackend> {
    if (client.backend !== undefined && !client.backend.isDestroyed()) return client.backend;
    for (;;) {
      if (this.closed) throw new Error("PostgreSQL wire pooler is closed");
      const idle = this.idleBackends.pop();
      if (idle !== undefined && !idle.isDestroyed()) return this.attach(client, idle);
      if (this.backendCount < this.maxBackendConnections) return this.attach(client, await this.connectBackend());
      await new Promise<void>((resolve) => this.waiters.push(resolve));
    }
  }

  releaseAtTransactionBoundary(backend: PoolerBackend): void {
    if (backend.isDestroyed() || this.closed) return;
    this.metricValues.transactionBoundaryReleases += 1;
    this.idleBackends.push(backend);
    this.notifyWaiter();
  }

  destroyBackend(backend: PoolerBackend): void {
    if (!this.backends.has(backend)) return;
    this.backends.delete(backend);
    const owner = backend.owner;
    if (owner !== undefined) owner.backend = undefined;
    backend.owner = undefined;
    const idleIndex = this.idleBackends.indexOf(backend);
    if (idleIndex >= 0) this.idleBackends.splice(idleIndex, 1);
    this.backendCount -= 1;
    backend.markDestroyed();
    this.notifyWaiter();
  }

  private async resetSessionBackend(backend: PoolerBackend): Promise<void> {
    const clean = await backend.beginReset().catch(() => false);
    if (clean && !this.closed) {
      this.idleBackends.push(backend);
      this.notifyWaiter();
    } else {
      this.destroyBackend(backend);
    }
  }

  private async writeStartup(socket: Socket, parameters: Record<string, string>): Promise<void> {
    socket.write(frameBytes("R", int32(0)));
    const statuses = { ...this.firstParameterStatuses };
    if (parameters.application_name !== undefined) statuses.application_name = parameters.application_name;
    for (const [name, value] of Object.entries(statuses)) socket.write(frameBytes("S", Buffer.concat([cstring(name), cstring(value)])));
    socket.write(frameBytes("K", Buffer.concat([uint32(this.firstKey.pid), uint32(this.firstKey.secretKey)])));
    socket.write(frameBytes("Z", Buffer.from("I", "latin1")));
  }

  private async handleClient(socket: Socket): Promise<void> {
    socket.setNoDelay(true);
    const stream = new PostgresWireStream(socket);
    let startup: Buffer | undefined;
    for (;;) {
      startup = await stream.readStartupBody();
      if (startup.length === 4) {
        const code = startup.readUInt32BE(0);
        if (code === 80877103 || code === 80877104) {
          socket.write("N");
          continue;
        }
      }
      break;
    }
    if (startup === undefined || startup.length < 4 || startup.readUInt32BE(0) !== 196608) {
      socket.destroy();
      return;
    }
    const startupParameters = parseKeyValues(startup);
    const client: PoolerClient = { id: ++this.clientSequence, socket, backend: undefined, closed: false };
    this.clients.add(client);
    await this.writeStartup(socket, startupParameters);
    try {
      for (;;) {
        const frame = await stream.readFrame();
        if (frame.type === "X") break;
        if (frame.type === "p") continue;
        const backend = await this.acquire(client);
        if (frame.type === "Q" || frame.type === "S" || frame.type === "F") backend.inflightUnits += 1;
        backend.writeRaw(frame.raw);
      }
    } catch {
    } finally {
      client.closed = true;
      this.clients.delete(client);
      socket.destroy();
      const backend = client.backend;
      client.backend = undefined;
      if (backend !== undefined) {
        if (backend.owner === client) backend.owner = undefined;
        if (this.mode === "session" && backend.txStatus === "I" && backend.inflightUnits === 0 && !backend.isDestroyed()) {
          void this.resetSessionBackend(backend);
        } else {
          this.destroyBackend(backend);
        }
      }
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.server?.close();
    for (const client of [...this.clients]) client.socket.destroy();
    for (const backend of [...this.backends]) this.destroyBackend(backend);
    for (const waiter of this.waiters.splice(0)) waiter();
    await new Promise<void>((resolve) => setImmediate(resolve));
  }
}

export async function startPostgresWirePooler(options: { upstreamUrl: string; mode: PostgresWirePoolerMode; maxBackendConnections?: number }): Promise<PostgresWirePooler> {
  return await PostgresWirePooler.start(options);
}
