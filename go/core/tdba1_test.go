package core

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestGCMStreamMatchesStandardLibrary(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	nonce := bytes.Repeat([]byte{3}, 12)
	aad := []byte("TDBA1\n\x00\x00\x00\x10canonical header")
	plaintextOriginal := make([]byte, 100003)
	plaintext := plaintextOriginal
	if _, err := rand.Read(plaintext); err != nil {
		t.Fatal(err)
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	want := aead.Seal(nil, nonce, plaintext, aad)

	var out bytes.Buffer
	writer, err := newGCMEncryptWriter(&out, key, nonce, aad)
	if err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{1, 7, 4096, 31, 65535, 1000, 29389} {
		if len(plaintext) == 0 {
			break
		}
		if size > len(plaintext) {
			size = len(plaintext)
		}
		if _, err := writer.Write(plaintext[:size]); err != nil {
			t.Fatalf("write chunk %d: %v", size, err)
		}
		plaintext = plaintext[size:]
	}
	if len(plaintext) != 0 {
		t.Fatalf("chunking fixture did not consume plaintext: %d", len(plaintext))
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), want) {
		t.Fatalf("streaming GCM mismatch: got %x want %x", out.Bytes()[:64], want[:64])
	}

	reader, err := newGCMDecryptReader(bytes.NewReader(out.Bytes()), key, nonce, aad)
	if err != nil {
		t.Fatal(err)
	}
	decrypted, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	if !bytes.Equal(decrypted, plaintextOriginal) {
		t.Fatal("streaming decrypt plaintext mismatch")
	}
}

func TestGCMStreamRejectsTagAndAADMismatch(t *testing.T) {
	key := bytes.Repeat([]byte{8}, 32)
	nonce := bytes.Repeat([]byte{2}, 12)
	aad := []byte("aad")
	plaintext := []byte("secret payload")
	block, _ := aes.NewCipher(key)
	aead, _ := cipher.NewGCM(block)
	sealed := aead.Seal(nil, nonce, plaintext, aad)

	corrupted := append([]byte(nil), sealed...)
	corrupted[len(corrupted)-1] ^= 1
	reader, _ := newGCMDecryptReader(bytes.NewReader(corrupted), key, nonce, aad)
	if _, err := io.ReadAll(reader); !errors.Is(err, ErrArtifactCorrupt) {
		t.Fatalf("expected ARTIFACT_CORRUPT for tag corruption, got %v", err)
	}

	reader, _ = newGCMDecryptReader(bytes.NewReader(sealed), key, nonce, []byte("wrong aad"))
	if _, err := io.ReadAll(reader); !errors.Is(err, ErrArtifactCorrupt) {
		t.Fatalf("expected ARTIFACT_CORRUPT for AAD mismatch, got %v", err)
	}
}

type testKeyProvider struct{}

func (testKeyProvider) WrapDataKey(ctx context.Context, keyID string, plaintext []byte) ([]byte, error) {
	out := append([]byte("wrapped:"), plaintext...)
	return out, nil
}
func (testKeyProvider) UnwrapDataKey(ctx context.Context, keyID string, wrapped []byte) ([]byte, error) {
	if !bytes.HasPrefix(wrapped, []byte("wrapped:")) {
		return nil, errors.New("bad test wrapping")
	}
	return append([]byte(nil), wrapped[len("wrapped:"):]...), nil
}
func (testKeyProvider) GetKeyState(ctx context.Context, keyID string) (KeyState, error) {
	return KeyStateActive, nil
}
func (testKeyProvider) DestroyKey(ctx context.Context, keyID string, evidence JSONObject) (*KeyDestructionReceipt, error) {
	return &KeyDestructionReceipt{KeyId: keyID, Destroyed: true}, nil
}

type xorWriteCloser struct{ w io.Writer }

func (x xorWriteCloser) Write(p []byte) (int, error) {
	q := make([]byte, len(p))
	for i := range p {
		q[i] = p[i] ^ 0xa5
	}
	return x.w.Write(q)
}
func (x xorWriteCloser) Close() error { return nil }

type xorReadCloser struct{ r io.Reader }

func (x xorReadCloser) Read(p []byte) (int, error) {
	n, err := x.r.Read(p)
	for i := 0; i < n; i++ {
		p[i] ^= 0xa5
	}
	return n, err
}
func (x xorReadCloser) Close() error { return nil }

type xorCodec struct{}

func (xorCodec) NewWriter(dst io.Writer) (io.WriteCloser, error) { return xorWriteCloser{w: dst}, nil }
func (xorCodec) NewReader(src io.Reader) (io.ReadCloser, error)  { return xorReadCloser{r: src}, nil }

func patternedPayload(size int) []byte {
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte((i*31 + i/17) % 251)
	}
	return payload
}

func TestWriteReadEnvelopeUnencrypted(t *testing.T) {
	payload := patternedPayload(100_000)
	manifest := manifestFixture()
	manifest.StoredByteLength = 999999
	manifest.StoredSha256 = strings.Repeat("f", 64)
	manifest.PayloadByteLength = 0
	manifest.PayloadSha256 = nil

	var envelope bytes.Buffer
	result, err := WriteEnvelope(context.Background(), &envelope, manifest, bytes.NewReader(payload), EnvelopeWriteOptions{})
	if err != nil {
		t.Fatalf("WriteEnvelope: %v", err)
	}
	if result.StoredByteLength != int64(envelope.Len()) {
		t.Fatalf("stored length %d != envelope length %d", result.StoredByteLength, envelope.Len())
	}
	sum := sha256.Sum256(envelope.Bytes())
	if result.StoredSha256 != hex.EncodeToString(sum[:]) {
		t.Fatal("stored digest mismatch")
	}
	if result.Manifest.PayloadSha256 == nil {
		t.Fatal("unencrypted manifest missing payloadSha256")
	}

	prefixLen := len(TDBA1Magic) + 4
	headerLen := int(binary.BigEndian.Uint32(envelope.Bytes()[len(TDBA1Magic):prefixLen]))
	header := envelope.Bytes()[prefixLen : prefixLen+headerLen]
	var obj map[string]any
	if err := json.Unmarshal(header, &obj); err != nil {
		t.Fatal(err)
	}
	if _, ok := obj["storedByteLength"]; ok {
		t.Fatal("header contains circular storedByteLength")
	}
	if _, ok := obj["storedSha256"]; ok {
		t.Fatal("header contains circular storedSha256")
	}
	if obj["payloadByteLength"] != "100000" {
		t.Fatalf("payloadByteLength is not decimal string: %#v", obj["payloadByteLength"])
	}

	var plaintext bytes.Buffer
	read, err := ReadEnvelope(context.Background(), bytes.NewReader(envelope.Bytes()), &plaintext, EnvelopeReadOptions{})
	if err != nil {
		t.Fatalf("ReadEnvelope: %v", err)
	}
	if !bytes.Equal(plaintext.Bytes(), payload) {
		t.Fatal("envelope plaintext round trip mismatch")
	}
	if read.Manifest.PayloadSha256 == nil || *read.Manifest.PayloadSha256 != read.PayloadSha256 {
		t.Fatal("verified payload digest missing/mismatched")
	}
}

func TestWriteEnvelopeRejectsOversizedHeaderBeforeWriting(t *testing.T) {
	manifest := manifestFixture()
	manifest.PayloadMediaType = "application/vnd.tenant-db.oversized+" + strings.Repeat("x", MaxTDBA1HeaderBytes)

	var envelope bytes.Buffer
	_, err := WriteEnvelope(context.Background(), &envelope, manifest, bytes.NewReader([]byte("small payload")), EnvelopeWriteOptions{})
	if !errors.Is(err, ErrArtifactFormatUnsupported) {
		t.Fatalf("oversized header error = %v, want ARTIFACT_FORMAT_UNSUPPORTED", err)
	}
	if envelope.Len() != 0 {
		t.Fatalf("oversized header wrote %d envelope bytes before rejection", envelope.Len())
	}
}

func TestWriteReadEnvelopeEncryptedWithKeyProvider(t *testing.T) {
	payload := patternedPayload(65537)
	manifest := manifestFixture()
	manifest.PayloadSha256 = nil
	keyProvider := testKeyProvider{}

	var envelope bytes.Buffer
	result, err := WriteEnvelope(context.Background(), &envelope, manifest, bytes.NewReader(payload), EnvelopeWriteOptions{
		KeyProvider: keyProvider, KeyID: "kek/test",
	})
	if err != nil {
		t.Fatalf("WriteEnvelope encrypted: %v", err)
	}
	if result.Manifest.Encryption == nil {
		t.Fatal("encryption metadata missing")
	}
	if result.Manifest.PayloadSha256 != nil {
		t.Fatal("encrypted artifact exposed cleartext payloadSha256 in header")
	}
	nonce, err := base64.RawURLEncoding.DecodeString(result.Manifest.Encryption.Nonce)
	if err != nil || len(nonce) != 12 {
		t.Fatalf("invalid nonce metadata: %v", err)
	}

	var plaintext bytes.Buffer
	read, err := ReadEnvelope(context.Background(), bytes.NewReader(envelope.Bytes()), &plaintext, EnvelopeReadOptions{KeyProvider: keyProvider})
	if err != nil {
		t.Fatalf("ReadEnvelope encrypted: %v", err)
	}
	if !bytes.Equal(plaintext.Bytes(), payload) {
		t.Fatal("encrypted envelope plaintext round trip mismatch")
	}
	if read.PayloadByteLength != int64(len(payload)) {
		t.Fatalf("plaintext length mismatch %d", read.PayloadByteLength)
	}

	corrupted := append([]byte(nil), envelope.Bytes()...)
	corrupted[len(corrupted)-1] ^= 1
	var sink bytes.Buffer
	if _, err := ReadEnvelope(context.Background(), bytes.NewReader(corrupted), &sink, EnvelopeReadOptions{KeyProvider: keyProvider}); !errors.Is(err, ErrArtifactCorrupt) {
		t.Fatalf("expected ARTIFACT_CORRUPT for trailing tag corruption, got %v", err)
	}
}

func TestEnvelopeZstdHook(t *testing.T) {
	codec := xorCodec{}
	if err := RegisterCompressionCodec("zstd", codec); err != nil {
		t.Fatal(err)
	}
	defer UnregisterCompressionCodec("zstd")

	payload := patternedPayload(4096)
	manifest := manifestFixture()
	manifest.Compression = ArtifactCompressionZstd
	manifest.PayloadSha256 = nil
	var envelope bytes.Buffer
	if _, err := WriteEnvelope(context.Background(), &envelope, manifest, bytes.NewReader(payload), EnvelopeWriteOptions{}); err != nil {
		t.Fatalf("WriteEnvelope zstd hook: %v", err)
	}
	if bytes.Contains(envelope.Bytes(), payload[:512]) {
		t.Fatal("compression hook was not applied to payload bytes")
	}
	var plaintext bytes.Buffer
	if _, err := ReadEnvelope(context.Background(), bytes.NewReader(envelope.Bytes()), &plaintext, EnvelopeReadOptions{}); err != nil {
		t.Fatalf("ReadEnvelope zstd hook: %v", err)
	}
	if !bytes.Equal(plaintext.Bytes(), payload) {
		t.Fatal("zstd hook round trip mismatch")
	}
}

func TestEnvelopeRejectsFormatViolations(t *testing.T) {
	payload := []byte("abc")
	manifest := manifestFixture()
	var envelope bytes.Buffer
	if _, err := WriteEnvelope(context.Background(), &envelope, manifest, bytes.NewReader(payload), EnvelopeWriteOptions{}); err != nil {
		t.Fatal(err)
	}

	badMagic := append([]byte(nil), envelope.Bytes()...)
	badMagic[0] = 'X'
	if _, err := ReadEnvelope(context.Background(), bytes.NewReader(badMagic), io.Discard, EnvelopeReadOptions{}); !errors.Is(err, ErrArtifactFormatUnsupported) {
		t.Fatalf("bad magic: expected format error, got %v", err)
	}

	// Inject forbidden catalog-only key into the header while preserving JSON validity.
	prefixLen := len(TDBA1Magic) + 4
	headerLen := int(binary.BigEndian.Uint32(envelope.Bytes()[len(TDBA1Magic):prefixLen]))
	header := envelope.Bytes()[prefixLen : prefixLen+headerLen]
	var obj map[string]any
	if err := json.Unmarshal(header, &obj); err != nil {
		t.Fatal(err)
	}
	obj["storedSha256"] = strings.Repeat("0", 64)
	newHeader, err := MarshalCanonical(obj)
	if err != nil {
		t.Fatal(err)
	}
	var bad bytes.Buffer
	bad.WriteString(TDBA1Magic)
	var lenbuf [4]byte
	binary.BigEndian.PutUint32(lenbuf[:], uint32(len(newHeader)))
	bad.Write(lenbuf[:])
	bad.Write(newHeader)
	bad.Write(envelope.Bytes()[prefixLen+headerLen:])
	if _, err := ReadEnvelope(context.Background(), bytes.NewReader(bad.Bytes()), io.Discard, EnvelopeReadOptions{}); !errors.Is(err, ErrArtifactCorrupt) {
		t.Fatalf("stored header key: expected schema-corruption error, got %v", err)
	}
}

type cancelAfterFirstRead struct {
	r      io.Reader
	cancel context.CancelFunc
	once   bool
}

func (r *cancelAfterFirstRead) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if !r.once && n > 0 {
		r.once = true
		r.cancel()
	}
	return n, err
}

func TestWriteEnvelopeCancellationDuringStreaming(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	payload := io.MultiReader(bytes.NewReader(patternedPayload(10000)), bytes.NewReader(patternedPayload(10000)))
	reader := &cancelAfterFirstRead{r: payload, cancel: cancel}
	var envelope bytes.Buffer
	_, err := WriteEnvelope(ctx, &envelope, manifestFixture(), reader, EnvelopeWriteOptions{})
	if !errors.Is(err, ErrCancelled) {
		t.Fatalf("expected CANCELLED during payload streaming, got %v", err)
	}
}

func TestManifestHeaderSha256MatchesCanonicalHeader(t *testing.T) {
	manifest := manifestFixture()
	manifest.StoredByteLength = 999
	manifest.StoredSha256 = strings.Repeat("f", 64)
	header, err := CanonicalManifestHeader(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(header, []byte("storedByteLength")) || bytes.Contains(header, []byte("storedSha256")) {
		t.Fatalf("catalog-only measurements leaked into header: %s", header)
	}
	digest, err := ManifestHeaderSha256(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if digest != SHA256Hex(header) {
		t.Fatalf("manifest header digest mismatch: %s", digest)
	}
}

func TestGCMEncryptedPayloadCapIncludesTag(t *testing.T) {
	key := bytes.Repeat([]byte{9}, 32)
	nonce := bytes.Repeat([]byte{4}, 12)
	aad := []byte("cap-aad")
	const cap = int64(1024)
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name          string
		ciphertextLen int64
		wantPass      bool
	}{
		{"cap-16 ciphertext boundary accepted", cap - 16, true},
		{"cap-15 ciphertext rejected", cap - 15, false},
		{"cap ciphertext rejected", cap, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plaintext := make([]byte, tc.ciphertextLen)
			for i := range plaintext {
				plaintext[i] = byte(i)
			}

			var encrypted bytes.Buffer
			writer, err := newGCMEncryptWriterWithLimit(&encrypted, key, nonce, aad, cap)
			if err != nil {
				t.Fatal(err)
			}
			_, writeErr := writer.Write(plaintext)
			closeErr := writer.Close()
			if tc.wantPass {
				if writeErr != nil || closeErr != nil {
					t.Fatalf("boundary write failed: write=%v close=%v", writeErr, closeErr)
				}
				if int64(encrypted.Len()) != tc.ciphertextLen+16 {
					t.Fatalf("encrypted length %d, want ciphertext+tag %d", encrypted.Len(), tc.ciphertextLen+16)
				}
			} else if !errors.Is(writeErr, ErrArtifactFormatUnsupported) {
				t.Fatalf("oversized write error = %v, want ARTIFACT_FORMAT_UNSUPPORTED", writeErr)
			}

			sealed := aead.Seal(nil, nonce, plaintext, aad)
			reader, err := newGCMDecryptReaderWithLimit(bytes.NewReader(sealed), key, nonce, aad, cap)
			if err != nil {
				t.Fatal(err)
			}
			decrypted, readErr := io.ReadAll(reader)
			if tc.wantPass {
				if readErr != nil {
					t.Fatalf("boundary read failed: %v", readErr)
				}
				if !bytes.Equal(decrypted, plaintext) {
					t.Fatal("boundary read plaintext mismatch")
				}
			} else if !errors.Is(readErr, ErrArtifactFormatUnsupported) {
				t.Fatalf("oversized read error = %v, want ARTIFACT_FORMAT_UNSUPPORTED", readErr)
			}
		})
	}

	if _, err := newGCMEncryptWriterWithLimit(io.Discard, key, nonce, aad, 15); err == nil {
		t.Fatal("cap below the tag length accepted")
	}
	if _, err := newGCMEncryptWriterWithLimit(io.Discard, key, nonce, aad, MaxTDBA1GCMEncryptedPayloadBytes+1); err == nil {
		t.Fatal("test seam allowed raising the normative cap")
	}
}

func TestManifestValidationDoesNotApplyGCMCapToPlaintextLength(t *testing.T) {
	manifest := manifestFixture()
	encryption := ArtifactEncryption{
		Algorithm: ArtifactEncryptionAlgorithmAES256GCM, KeyId: "kek/1",
		WrappedDataKey: base64.RawURLEncoding.EncodeToString([]byte("wrapped-key")),
		Nonce:          base64.RawURLEncoding.EncodeToString([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}),
		AADProfile:     ArtifactAADProfileTDBA1v1,
	}
	manifest.Encryption = &encryption
	manifest.PayloadSha256 = nil
	manifest.PayloadByteLength = MaxTDBA1GCMEncryptedPayloadBytes + 1
	if err := manifest.Validate(); err != nil {
		t.Fatalf("plaintext payloadByteLength was incorrectly capped by manifest validation: %v", err)
	}
}
