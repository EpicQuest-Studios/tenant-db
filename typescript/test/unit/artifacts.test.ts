import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import {
  TDBA1_PREFIX_LENGTH,
  TenantDbError,
  buildTdbtar1Archive,
  buildTdbtar1Stream,
  bytesToHex,
  concatBytes,
  decodeTdba1Envelope,
  decodeTdba1EnvelopeStreamToStaging,
  deserializeTdba1Header,
  encodeTdba1Envelope,
  encodeTdba1EnvelopeStream,
  hexToBytes,
  inspectZstdFrameBlockTypes,
  validateTdbtar1Archive,
  validateTdbtar1EntryName,
  validateTdbtar1Stream,
} from "../../src/core/index.js";

const payload = new TextEncoder().encode("hello world");
const dataKey = hexToBytes("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f");
const nonce = hexToBytes("000102030405060708090a0b");

function manifest(overrides: Record<string, unknown> = {}) {
  return {
    formatVersion: 1,
    envelope: "tdba1",
    artifactId: "019b8f3a-0001-7000-8000-000000000001",
    purpose: "backup",
    artifactKind: "sqlite-database-image",
    engine: "sqlite",
    isolation: "sqlite-database",
    coverage: "complete-post-freeze",
    payloadMediaType: "application/vnd.sqlite3",
    compression: "none",
    payloadByteLength: "11",
    payloadSha256: "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9",
    createdAt: "2026-01-02T03:04:05.006Z",
    ...overrides,
  };
}

function encryptedManifest() {
  const wire: Record<string, unknown> = manifest({
    artifactId: "019b8f3a-0002-7000-8000-000000000002",
    encryption: {
      algorithm: "AES-256-GCM",
      keyId: "test-kek-v1",
      wrappedDataKey: "d3JhcHBlZC1kYXRhLWtleQ",
      nonce: "AAECAwQFBgcICQoL",
      aadProfile: "tdba1-v1",
    },
  });
  delete wire.payloadSha256;
  return wire;
}

async function* chunksOf(bytes: Uint8Array, size: number): AsyncIterable<Uint8Array> {
  for (let offset = 0; offset < bytes.length; offset += size) {
    yield bytes.slice(offset, offset + size);
  }
}

async function collect(stream: AsyncIterable<Uint8Array>): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  for await (const chunk of stream) {
    chunks.push(chunk);
  }
  return concatBytes(...chunks);
}

test("unencrypted tdba1 encode/decode round-trip validates digest and framing", () => {
  const header = deserializeTdba1Header(manifest());
  const encoded = encodeTdba1Envelope(header, payload);
  assert.equal(new TextDecoder().decode(encoded.bytes.slice(0, 6)), "TDBA1\n");
  const decoded = decodeTdba1Envelope(encoded.bytes);
  assert.deepEqual(decoded.payload, payload);
  assert.equal(decoded.header.artifactId, header.artifactId);
});

test("encrypted tdba1 encode/decode round-trip and streaming encoder are deterministic for fixed test material", async () => {
  const header = deserializeTdba1Header(encryptedManifest());
  const encoded = encodeTdba1Envelope(header, payload, { encryptionMaterial: { dataKey, nonce } });
  const decoded = decodeTdba1Envelope(encoded.bytes, { encryptionMaterial: { dataKey, nonce } });
  assert.deepEqual(decoded.payload, payload);

  async function* plaintext(): AsyncIterable<Uint8Array> {
    yield payload.slice(0, 5);
    yield payload.slice(5);
  }
  const streamed = await collect(encodeTdba1EnvelopeStream(header, plaintext(), { encryptionMaterial: { dataKey, nonce } }));
  assert.equal(bytesToHex(streamed), bytesToHex(encoded.bytes));
});

test("streaming tdba1 decoder commits staging only after authentication succeeds", async () => {
  const header = deserializeTdba1Header(encryptedManifest());
  const encoded = encodeTdba1Envelope(header, payload, { encryptionMaterial: { dataKey, nonce } });
  const written: Uint8Array[] = [];
  let committed = false;
  let aborted = false;
  const metadata = await decodeTdba1EnvelopeStreamToStaging(
    chunksOf(encoded.bytes, 7),
    {
      write(chunk) { written.push(chunk); },
      commit() { committed = true; },
      abort() { aborted = true; },
    },
    { encryptionMaterial: { dataKey, nonce } },
  );
  assert.equal(metadata.plaintextByteLength, 11n);
  assert.equal(committed, true);
  assert.equal(aborted, false);
  assert.deepEqual(concatBytes(...written), payload);
});

test("tampered trailing tag aborts streaming staging and never commits plaintext", async () => {
  const header = deserializeTdba1Header(encryptedManifest());
  const encoded = encodeTdba1Envelope(header, payload, { encryptionMaterial: { dataKey, nonce } });
  const tampered = new Uint8Array(encoded.bytes);
  tampered[tampered.length - 1] = (tampered[tampered.length - 1] ?? 0) ^ 1;
  let committed = false;
  let aborted = false;
  await assert.rejects(
    decodeTdba1EnvelopeStreamToStaging(
      chunksOf(tampered, 5),
      {
        write() { /* staging sink intentionally discards in memory */ },
        commit() { committed = true; },
        abort() { aborted = true; },
      },
      { encryptionMaterial: { dataKey, nonce } },
    ),
    (error: unknown) => error instanceof TenantDbError && error.code === "ARTIFACT_CORRUPT",
  );
  assert.equal(committed, false);
  assert.equal(aborted, true);
});

test("staging sink failures propagate as sink errors rather than artifact corruption", async () => {
  const header = deserializeTdba1Header(manifest());
  const encoded = encodeTdba1Envelope(header, payload);
  const sinkFailure = new Error("staging disk write failed");
  let aborted = false;
  await assert.rejects(
    decodeTdba1EnvelopeStreamToStaging(chunksOf(encoded.bytes, 3), {
      write() { throw sinkFailure; },
      abort() { aborted = true; },
    }),
    (error: unknown) => error === sinkFailure,
  );
  assert.equal(aborted, true);
});

test("zstd tdba1 payload decodes through streaming staging", async () => {
  const header = deserializeTdba1Header(manifest({ compression: "zstd", artifactId: "019b8f3a-0003-7000-8000-000000000003" }));
  const encoded = encodeTdba1Envelope(header, payload);
  const written: Uint8Array[] = [];
  await decodeTdba1EnvelopeStreamToStaging(chunksOf(encoded.bytes, 11), {
    write(chunk) { written.push(chunk); },
  });
  assert.deepEqual(concatBytes(...written), payload);
});

test("artifact headers reject circular stored fields and invalid encryption metadata", () => {
  assert.throws(() => deserializeTdba1Header({ ...manifest(), storedByteLength: "1" }), TenantDbError);
  assert.throws(
    () => deserializeTdba1Header({ ...encryptedManifest(), encryption: { algorithm: "AES-256-GCM", keyId: "k", wrappedDataKey: "eA", nonce: "AA", aadProfile: "tdba1-v1" } }),
    TenantDbError,
  );
});

test("tdbtar1 builder creates a valid deterministic archive and validator reports sorted entries", () => {
  const archive = buildTdbtar1Archive([
    { name: "tables/000002.csv", data: new TextEncoder().encode("b") },
    { name: "tables/000001.csv", data: new TextEncoder().encode("a") },
  ]);
  const result = validateTdbtar1Archive(archive);
  assert.deepEqual(
    result.entries.map((entry) => [entry.name, entry.byteLength, entry.dataOffset]),
    [
      ["tables/000001.csv", 1, 512],
      ["tables/000002.csv", 1, 1536],
    ],
  );
  assert.equal(archive.length, 3072);
});

test("tdbtar1 rejects forbidden typeflags and malformed archives", () => {
  const archive = buildTdbtar1Archive([{ name: "tables/000001.csv", data: new Uint8Array() }]);
  const badType = new Uint8Array(archive);
  badType[156] = "x".charCodeAt(0);
  assert.throws(
    () => validateTdbtar1Archive(badType),
    (error: unknown) => error instanceof TenantDbError && error.code === "ARTIFACT_FORMAT_UNSUPPORTED",
  );
  assert.throws(
    () => validateTdbtar1Archive(archive.slice(0, 100)),
    (error: unknown) => error instanceof TenantDbError && error.code === "ARTIFACT_CORRUPT",
  );
});

test("tdba1 encrypted payload cap is tag-inclusive at cap-16, cap-15, and cap boundaries", async () => {
  for (const length of [16, 17, 32]) {
    const headerWire = { ...encryptedManifest(), payloadByteLength: String(length) };
    const header = deserializeTdba1Header(headerWire);
    const plaintext = new Uint8Array(length);
    const material = { encryptionMaterial: { dataKey, nonce } };
    const capped = { ...material, maxEncryptedPayloadBytes: 32n };
    if (length === 16) {
      const encoded = encodeTdba1Envelope(header, plaintext, capped);
      assert.deepEqual(decodeTdba1Envelope(encoded.bytes, capped).payload, plaintext);
      const streamed = await collect(encodeTdba1EnvelopeStream(header, chunksOf(plaintext, 5), capped));
      assert.equal(bytesToHex(streamed), bytesToHex(encoded.bytes));
      continue;
    }

    assert.throws(
      () => encodeTdba1Envelope(header, plaintext, capped),
      (error: unknown) => error instanceof TenantDbError && error.code === "ARTIFACT_FORMAT_UNSUPPORTED",
    );
    await assert.rejects(
      collect(encodeTdba1EnvelopeStream(header, chunksOf(plaintext, 5), capped)),
      (error: unknown) => error instanceof TenantDbError && error.code === "ARTIFACT_FORMAT_UNSUPPORTED",
    );

    const decodableAtDefaultCap = encodeTdba1Envelope(header, plaintext, material);
    assert.throws(
      () => decodeTdba1Envelope(decodableAtDefaultCap.bytes, capped),
      (error: unknown) => error instanceof TenantDbError && error.code === "ARTIFACT_FORMAT_UNSUPPORTED",
    );
    let aborted = false;
    await assert.rejects(
      decodeTdba1EnvelopeStreamToStaging(chunksOf(decodableAtDefaultCap.bytes, 7), {
        write() { /* discard staged plaintext */ },
        abort() { aborted = true; },
      }, capped),
      (error: unknown) => error instanceof TenantDbError && error.code === "ARTIFACT_FORMAT_UNSUPPORTED",
    );
    assert.equal(aborted, true);
  }
});

test("zstd encoder emits a real compressed block and strict frame validation rejects malformed, truncated, and trailing bytes", () => {
  const compressible = new TextEncoder().encode("a".repeat(256));
  const digest = createHash("sha256").update(compressible).digest("hex");
  const header = deserializeTdba1Header(manifest({
    artifactId: "019b8f3a-0004-7000-8000-000000000004",
    compression: "zstd",
    payloadByteLength: String(compressible.length),
    payloadSha256: digest,
  }));
  const encoded = encodeTdba1Envelope(header, compressible);
  const storedPayload = encoded.bytes.slice(TDBA1_PREFIX_LENGTH + encoded.headerByteLength);
  assert.deepEqual(inspectZstdFrameBlockTypes(storedPayload), ["compressed"]);
  assert.deepEqual(decodeTdba1Envelope(encoded.bytes).payload, compressible);

  const malformed = new Uint8Array(encoded.bytes);
  malformed[TDBA1_PREFIX_LENGTH + encoded.headerByteLength] = (malformed[TDBA1_PREFIX_LENGTH + encoded.headerByteLength] ?? 0) ^ 1;
  const trailing = concatBytes(encoded.bytes, new Uint8Array([0]));
  for (const candidate of [malformed, encoded.bytes.slice(0, -1), trailing]) {
    assert.throws(
      () => decodeTdba1Envelope(candidate),
      (error: unknown) => error instanceof TenantDbError && error.code === "ARTIFACT_CORRUPT",
    );
  }
});

test("streaming tdbtar1 builder is byte-identical to the buffer helper and streaming validator handles split chunks", async () => {
  const first = new TextEncoder().encode("alpha");
  const second = new TextEncoder().encode("beta");
  const streamEntry = (name: string, data: Uint8Array) => ({ name, byteLength: data.length, stream: chunksOf(data, 2) });
  const streamed = await collect(buildTdbtar1Stream([
    streamEntry("tables/000002.csv", second),
    streamEntry("tables/000001.csv", first),
  ]));
  const buffered = buildTdbtar1Archive([
    { name: "tables/000002.csv", data: second },
    { name: "tables/000001.csv", data: first },
  ]);
  assert.equal(bytesToHex(streamed), bytesToHex(buffered));
  const result = await validateTdbtar1Stream(chunksOf(streamed, 7));
  assert.deepEqual(result, validateTdbtar1Archive(buffered));
  await assert.rejects(
    validateTdbtar1Stream(chunksOf(streamed.slice(0, streamed.length - 1), 7)),
    (error: unknown) => error instanceof TenantDbError && error.code === "ARTIFACT_CORRUPT",
  );
});

test("tdbtar1 entry validation rejects empty interior path segments", () => {
  assert.throws(
    () => validateTdbtar1EntryName("tables//000001.csv"),
    (error: unknown) => error instanceof TenantDbError && error.code === "ARTIFACT_FORMAT_UNSUPPORTED",
  );
  assert.throws(
    () => validateTdbtar1EntryName("tables/../000001.csv"),
    (error: unknown) => error instanceof TenantDbError && error.code === "ARTIFACT_FORMAT_UNSUPPORTED",
  );
});

test("tdba1 rejects an oversized declared header before allocating it", () => {
  const oversizedPrefix = hexToBytes("54444241310a01000001");
  assert.throws(
    () => decodeTdba1Envelope(oversizedPrefix),
    (error: unknown) => error instanceof TenantDbError && error.code === "ARTIFACT_FORMAT_UNSUPPORTED",
  );
});
