package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"sync"
)

const (
	// TDBA1Magic is the exact envelope magic including its newline.
	TDBA1Magic = "TDBA1\n"
	// TDBA1Version is the only format version in v1.
	TDBA1Version = 1
	// MaxTDBA1HeaderBytes is a defensive parser bound; the format itself uses uint32.
	MaxTDBA1HeaderBytes = 16 << 20
	// MaxTDBA1GCMEncryptedPayloadBytes is the v1 32 GiB AES-GCM payload cap.
	MaxTDBA1GCMEncryptedPayloadBytes int64 = 34359738368
)

// CompressionCodec is the streaming compression hook boundary. Implementations
// must not require whole-payload memory materialization. The zstd hook is
// registered by an adapter package so core retains zero external dependencies.
type CompressionCodec interface {
	NewWriter(dst io.Writer) (io.WriteCloser, error)
	NewReader(src io.Reader) (io.ReadCloser, error)
}

var compressionRegistry = struct {
	sync.RWMutex
	codecs map[string]CompressionCodec
}{codecs: make(map[string]CompressionCodec)}

// RegisterCompressionCodec registers a streaming compression implementation.
// The built-in "none" codec cannot be replaced. Registering the same concrete
// codec instance under the same name is idempotent; conflicting registrations fail.
func RegisterCompressionCodec(name string, codec CompressionCodec) error {
	if name == "" || name == string(ArtifactCompressionNone) || codec == nil {
		return fmt.Errorf("invalid compression codec registration %q", name)
	}
	compressionRegistry.Lock()
	defer compressionRegistry.Unlock()
	if existing, ok := compressionRegistry.codecs[name]; ok {
		existingValue := reflect.ValueOf(existing)
		newValue := reflect.ValueOf(codec)
		if existingValue.Type() == newValue.Type() && existingValue.Type().Comparable() && existingValue.Interface() == newValue.Interface() {
			return nil
		}
		return fmt.Errorf("compression codec %q already registered", name)
	}
	compressionRegistry.codecs[name] = codec
	return nil
}

// UnregisterCompressionCodec removes a codec registration. It is intended for
// tests; production composition should register once during init/startup.
func UnregisterCompressionCodec(name string) {
	compressionRegistry.Lock()
	delete(compressionRegistry.codecs, name)
	compressionRegistry.Unlock()
}

func lookupCompressionCodec(name string) (CompressionCodec, bool) {
	compressionRegistry.RLock()
	codec, ok := compressionRegistry.codecs[name]
	compressionRegistry.RUnlock()
	return codec, ok
}

// EnvelopeWriteOptions controls tdba1 production. KeyProvider is used when
// KeyID requests encryption. DataKey/Nonce may be supplied only for deterministic
// conformance fixtures; production callers must leave them nil so fresh random
// values are generated for every artifact.
type EnvelopeWriteOptions struct {
	KeyProvider    KeyProvider
	KeyID          string
	DataKey        []byte
	Nonce          []byte
	WrappedDataKey []byte
	TempDir        string
	// MaxEncryptedPayloadBytes is an internal conformance/test seam that may
	// lower, but never raise, the normative ciphertext-plus-tag cap. Zero uses
	// the 32 GiB v1 limit.
	MaxEncryptedPayloadBytes int64
}

// EnvelopeWriteResult is the completed manifest plus exact post-publication
// measurements of the complete envelope byte stream.
type EnvelopeWriteResult struct {
	Manifest         TenantArtifactManifest
	StoredByteLength int64
	StoredSha256     string
}

// WriteEnvelope spools plaintext in bounded chunks to measure it, writes a
// canonical tdba1 header, then streams compression and optional AES-256-GCM
// encryption without whole-artifact memory materialization. The plaintext
// reader is consumed once. The temporary spool is removed by this function.
func WriteEnvelope(ctx context.Context, dst io.Writer, input TenantArtifactManifest, plaintext io.Reader, options EnvelopeWriteOptions) (*EnvelopeWriteResult, error) {
	if dst == nil || plaintext == nil {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "nil artifact stream", false)
	}
	if err := ContextError("tdba1.write", ctx.Err()); err != nil {
		return nil, err
	}
	if input.FormatVersion != TDBA1Version || input.Envelope != ArtifactEnvelopeTDBA1 {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "unsupported artifact format version or envelope", false)
	}
	if err := input.Compression.Validate(); err != nil {
		return nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "unsupported artifact compression", false, err)
	}

	manifest := input
	manifest.StoredByteLength = 0
	manifest.StoredSha256 = ""

	encrypt := options.KeyID != "" || manifest.Encryption != nil
	var dataKey, nonce []byte
	if encrypt {
		var err error
		dataKey, nonce, err = prepareEnvelopeEncryption(ctx, &manifest, options)
		if err != nil {
			return nil, err
		}
		defer clearBytes(dataKey)
	} else if manifest.Encryption != nil {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "inconsistent artifact encryption metadata", false)
	}

	spool, payloadLength, payloadDigest, err := spoolEnvelopePayload(ctx, plaintext, options.TempDir)
	if err != nil {
		return nil, err
	}
	defer func() {
		name := spool.Name()
		_ = spool.Close()
		_ = os.Remove(name)
	}()

	manifest.PayloadByteLength = payloadLength
	if encrypt {
		manifest.PayloadSha256 = nil
	} else {
		manifest.PayloadSha256 = &payloadDigest
	}
	if err := manifest.ValidateHeader(); err != nil {
		return nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "invalid artifact manifest", false, err)
	}
	var compressionCodec CompressionCodec
	if manifest.Compression == ArtifactCompressionZstd {
		var ok bool
		compressionCodec, ok = lookupCompressionCodec(string(ArtifactCompressionZstd))
		if !ok {
			return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "zstd compression hook is not registered", false)
		}
	}

	header, err := CanonicalManifestHeader(manifest)
	if err != nil {
		return nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "cannot serialize canonical artifact header", false, err)
	}
	if len(header) > MaxTDBA1HeaderBytes {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "canonical artifact header exceeds the 16 MiB tdba1 v1 limit", false)
	}
	if uint64(len(header)) > uint64(^uint32(0)) {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "artifact header exceeds uint32 length", false)
	}

	envelopeHash := sha256.New()
	measured := &countingHashWriter{w: contextWriter{ctx: ctx, w: dst}, h: envelopeHash}
	var prefix bytes.Buffer
	prefix.WriteString(TDBA1Magic)
	var lengthBytes [4]byte
	binary.BigEndian.PutUint32(lengthBytes[:], uint32(len(header)))
	prefix.Write(lengthBytes[:])
	prefix.Write(header)
	if _, err := measured.Write(prefix.Bytes()); err != nil {
		return nil, WrapError(ErrorCodeTransferFailed, "tdba1.write", "failed writing artifact header", true, err)
	}
	aad := append([]byte(nil), prefix.Bytes()...)

	var payloadOut io.Writer = measured
	var encryptor *gcmEncryptWriter
	if encrypt {
		encryptedPayloadCap, capErr := effectiveEncryptedPayloadCap(options.MaxEncryptedPayloadBytes)
		if capErr != nil {
			return nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "invalid artifact encryption cap", false, capErr)
		}
		if manifest.Compression == ArtifactCompressionNone && manifest.PayloadByteLength > encryptedPayloadCap-16 {
			return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "AES-256-GCM artifact payload exceeds 32 GiB", false)
		}
		encryptor, err = newGCMEncryptWriterWithLimit(measured, dataKey, nonce, aad, encryptedPayloadCap)
		if err != nil {
			return nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "cannot initialize artifact encryption", false, err)
		}
		payloadOut = encryptor
	}

	var compressor io.WriteCloser
	if manifest.Compression == ArtifactCompressionZstd {
		compressor, err = compressionCodec.NewWriter(payloadOut)
		if err != nil {
			return nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "cannot initialize zstd compression", false, err)
		}
		payloadOut = compressor
	}

	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		return nil, WrapError(ErrorCodeTransferFailed, "tdba1.write", "cannot rewind artifact staging file", true, err)
	}
	_, copyErr := io.Copy(payloadOut, spool)
	if compressor != nil {
		closeErr := compressor.Close()
		if copyErr == nil {
			copyErr = closeErr
		}
	}
	if encryptor != nil {
		closeErr := encryptor.Close()
		if copyErr == nil {
			copyErr = closeErr
		}
	}
	if copyErr != nil {
		if IsCode(copyErr, ErrorCodeArtifactFormatUnsupported) || IsCode(copyErr, ErrorCodeCancelled) || IsCode(copyErr, ErrorCodeDeadlineExceeded) {
			return nil, copyErr
		}
		return nil, WrapError(ErrorCodeTransferFailed, "tdba1.write", "failed streaming artifact payload", true, copyErr)
	}
	if err := ContextError("tdba1.write", ctx.Err()); err != nil {
		return nil, err
	}

	manifest.StoredByteLength = measured.n
	manifest.StoredSha256 = hex.EncodeToString(envelopeHash.Sum(nil))
	return &EnvelopeWriteResult{Manifest: manifest, StoredByteLength: manifest.StoredByteLength, StoredSha256: manifest.StoredSha256}, nil
}

func prepareEnvelopeEncryption(ctx context.Context, manifest *TenantArtifactManifest, options EnvelopeWriteOptions) ([]byte, []byte, error) {
	dataKey := append([]byte(nil), options.DataKey...)
	nonce := append([]byte(nil), options.Nonce...)
	if manifest.Encryption != nil {
		if len(dataKey) != 32 {
			return nil, nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "pre-encrypted manifest requires a 32-byte data key", false)
		}
		decodedNonce, err := base64.RawURLEncoding.DecodeString(manifest.Encryption.Nonce)
		if err != nil || len(decodedNonce) != 12 {
			return nil, nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "pre-encrypted manifest has an invalid nonce", false)
		}
		if len(nonce) != 0 && !bytes.Equal(nonce, decodedNonce) {
			return nil, nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "nonce override conflicts with manifest", false)
		}
		if err := manifest.Encryption.Validate(); err != nil {
			return nil, nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "invalid artifact encryption metadata", false, err)
		}
		return dataKey, decodedNonce, nil
	}

	if len(dataKey) == 0 {
		dataKey = make([]byte, 32)
		if _, err := rand.Read(dataKey); err != nil {
			return nil, nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "cannot generate artifact data key", false, err)
		}
	}
	if len(dataKey) != 32 {
		return nil, nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "AES-256-GCM data key must be 32 bytes", false)
	}
	if len(nonce) == 0 {
		nonce = make([]byte, 12)
		if _, err := rand.Read(nonce); err != nil {
			clearBytes(dataKey)
			return nil, nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "cannot generate artifact nonce", false, err)
		}
	}
	if len(nonce) != 12 {
		return nil, nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "AES-256-GCM nonce must be 12 bytes", false)
	}

	wrapped := append([]byte(nil), options.WrappedDataKey...)
	if options.KeyProvider != nil {
		var err error
		wrapped, err = options.KeyProvider.WrapDataKey(ctx, options.KeyID, dataKey)
		if err != nil {
			clearBytes(dataKey)
			return nil, nil, err
		}
	}
	if len(wrapped) == 0 {
		clearBytes(dataKey)
		return nil, nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.write", "encryption requires a key provider or wrapped data key", false)
	}
	manifest.Encryption = &ArtifactEncryption{
		Algorithm:      ArtifactEncryptionAlgorithmAES256GCM,
		KeyId:          options.KeyID,
		WrappedDataKey: base64.RawURLEncoding.EncodeToString(wrapped),
		Nonce:          base64.RawURLEncoding.EncodeToString(nonce),
		AADProfile:     ArtifactAADProfileTDBA1v1,
	}
	return dataKey, nonce, nil
}

func spoolEnvelopePayload(ctx context.Context, plaintext io.Reader, tempDir string) (*os.File, int64, string, error) {
	spool, err := os.CreateTemp(tempDir, "tdba1-payload-*")
	if err != nil {
		return nil, 0, "", WrapError(ErrorCodeTransferFailed, "tdba1.write", "cannot create artifact staging file", true, err)
	}
	hash := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(spool, hash), contextReader{ctx: ctx, r: plaintext})
	syncErr := spool.Sync()
	if copyErr != nil {
		_ = spool.Close()
		_ = os.Remove(spool.Name())
		return nil, 0, "", WrapError(ErrorCodeTransferFailed, "tdba1.write", "failed reading artifact payload", true, copyErr)
	}
	if syncErr != nil {
		_ = spool.Close()
		_ = os.Remove(spool.Name())
		return nil, 0, "", WrapError(ErrorCodeTransferFailed, "tdba1.write", "failed syncing artifact staging file", true, syncErr)
	}
	return spool, n, hex.EncodeToString(hash.Sum(nil)), nil
}

// CanonicalManifestHeader returns the exact canonical JSON header projection
// for a manifest: all manifest members except catalog-only storedByteLength and
// storedSha256. The returned bytes are the bytes authenticated as part of AAD.
func CanonicalManifestHeader(manifest TenantArtifactManifest) ([]byte, error) {
	// Marshal through a methodless mirror: the catalog-complete manifest
	// validator requires storedSha256, while this function intentionally
	// projects those catalog-only fields out of the tdba1 header.
	type manifestSchema TenantArtifactManifest
	full, err := MarshalCanonical(manifestSchema(manifest))
	if err != nil {
		return nil, err
	}
	root, err := parseJSONValueTree(full)
	if err != nil {
		return nil, err
	}
	obj, ok := root.(map[string]any)
	if !ok {
		return nil, errors.New("artifact manifest is not an object")
	}
	delete(obj, "storedByteLength")
	delete(obj, "storedSha256")
	return MarshalCanonical(obj)
}

// ManifestHeaderSha256 computes the catalog manifestSha256 value required by
// SPEC.md §5.4 over the exact canonical header bytes.
func ManifestHeaderSha256(manifest TenantArtifactManifest) (string, error) {
	header, err := CanonicalManifestHeader(manifest)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(header)
	return hex.EncodeToString(sum[:]), nil
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := ContextError("tdba1.stream", r.ctx.Err()); err != nil {
		return 0, err
	}
	n, err := r.r.Read(p)
	if ctxErr := ContextError("tdba1.stream", r.ctx.Err()); ctxErr != nil {
		return n, ctxErr
	}
	return n, err
}

type contextWriter struct {
	ctx context.Context
	w   io.Writer
}

func (w contextWriter) Write(p []byte) (int, error) {
	if err := ContextError("tdba1.stream", w.ctx.Err()); err != nil {
		return 0, err
	}
	n, err := w.w.Write(p)
	if ctxErr := ContextError("tdba1.stream", w.ctx.Err()); ctxErr != nil {
		return n, ctxErr
	}
	return n, err
}

type countingHashWriter struct {
	w io.Writer
	h interface{ Write([]byte) (int, error) }
	n int64
}

func (w *countingHashWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	_, _ = w.h.Write(p[:n])
	w.n += int64(n)
	return n, err
}

// EnvelopeReadOptions controls tdba1 consumption. The destination passed to
// ReadEnvelope must be a staging destination: plaintext is necessarily emitted
// before the trailing GCM tag can be verified, and callers must discard it on error.
type EnvelopeReadOptions struct {
	KeyProvider     KeyProvider
	DataKey         []byte
	MaxPayloadBytes int64
	// MaxEncryptedPayloadBytes is an internal conformance/test seam that may
	// lower, but never raise, the normative ciphertext-plus-tag cap. Zero uses
	// the 32 GiB v1 limit.
	MaxEncryptedPayloadBytes int64
}

// EnvelopeReadResult reports the verified header manifest and measured plaintext.
type EnvelopeReadResult struct {
	Manifest          TenantArtifactManifest
	PayloadByteLength int64
	PayloadSha256     string
}

// ReadEnvelope streams one tdba1 envelope from src, validates its canonical
// header, decrypts/decompresses in the mandatory reverse order, verifies digest
// and trailing GCM authentication, and writes plaintext payload to dst. Dst must
// be staging storage and must not be activated or trusted when an error is returned.
func ReadEnvelope(ctx context.Context, src io.Reader, dst io.Writer, options EnvelopeReadOptions) (*EnvelopeReadResult, error) {
	if src == nil || dst == nil {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.read", "nil artifact stream", false)
	}
	if err := ContextError("tdba1.read", ctx.Err()); err != nil {
		return nil, err
	}
	magic := make([]byte, len(TDBA1Magic))
	if _, err := io.ReadFull(src, magic); err != nil {
		return nil, WrapError(ErrorCodeArtifactCorrupt, "tdba1.read", "truncated artifact envelope magic", false, err)
	}
	if string(magic) != TDBA1Magic {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.read", "unsupported artifact envelope magic", false)
	}
	var lengthBytes [4]byte
	if _, err := io.ReadFull(src, lengthBytes[:]); err != nil {
		return nil, WrapError(ErrorCodeArtifactCorrupt, "tdba1.read", "truncated artifact header length", false, err)
	}
	headerLength := binary.BigEndian.Uint32(lengthBytes[:])
	if headerLength == 0 || headerLength > MaxTDBA1HeaderBytes {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.read", "artifact header length outside accepted bounds", false)
	}
	header := make([]byte, int(headerLength))
	if _, err := io.ReadFull(src, header); err != nil {
		return nil, WrapError(ErrorCodeArtifactCorrupt, "tdba1.read", "truncated artifact canonical header", false, err)
	}
	manifest, err := parseEnvelopeManifestHeader(header)
	if err != nil {
		return nil, err
	}
	if err := ContextError("tdba1.read", ctx.Err()); err != nil {
		return nil, err
	}
	if options.MaxPayloadBytes > 0 && manifest.PayloadByteLength > options.MaxPayloadBytes {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.read", "artifact plaintext exceeds configured bound", false)
	}

	aad := make([]byte, 0, len(TDBA1Magic)+4+len(header))
	aad = append(aad, []byte(TDBA1Magic)...)
	aad = append(aad, lengthBytes[:]...)
	aad = append(aad, header...)

	ctxSrc := contextReader{ctx: ctx, r: src}
	ctxDst := contextWriter{ctx: ctx, w: dst}
	var payloadReader io.Reader = ctxSrc
	var decryptor *gcmDecryptReader
	if manifest.Encryption != nil {
		dataKey, err := envelopeReadDataKey(ctx, manifest.Encryption, options)
		if err != nil {
			return nil, err
		}
		defer clearBytes(dataKey)
		nonce, err := base64.RawURLEncoding.DecodeString(manifest.Encryption.Nonce)
		if err != nil || len(nonce) != 12 {
			return nil, NewError(ErrorCodeArtifactCorrupt, "tdba1.read", "artifact encryption nonce is invalid", false)
		}
		encryptedPayloadCap, capErr := effectiveEncryptedPayloadCap(options.MaxEncryptedPayloadBytes)
		if capErr != nil {
			return nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.read", "invalid artifact encryption cap", false, capErr)
		}
		decryptor, err = newGCMDecryptReaderWithLimit(ctxSrc, dataKey, nonce, aad, encryptedPayloadCap)
		if err != nil {
			return nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.read", "cannot initialize artifact decryption", false, err)
		}
		payloadReader = decryptor
	}

	plaintextReader := payloadReader
	var decompressor io.ReadCloser
	if manifest.Compression == ArtifactCompressionZstd {
		codec, ok := lookupCompressionCodec(string(ArtifactCompressionZstd))
		if !ok {
			return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.read", "zstd compression hook is not registered", false)
		}
		decompressor, err = codec.NewReader(payloadReader)
		if err != nil {
			return nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.read", "cannot initialize zstd decompression", false, err)
		}
		plaintextReader = decompressor
	}

	payloadHash := sha256.New()
	measured := &countingHashWriter{w: ctxDst, h: payloadHash}
	_, copyErr := io.Copy(measured, plaintextReader)
	if decompressor != nil {
		closeErr := decompressor.Close()
		if copyErr == nil {
			copyErr = closeErr
		}
		// A valid v1 payload contains exactly one compressed byte stream. Drain
		// what the decompressor did not consume so trailing plaintext/authenticated
		// bytes are rejected and stream termination reaches the GCM tag.
		var trailing int64
		trailing, closeErr = io.Copy(io.Discard, payloadReader)
		if copyErr == nil {
			copyErr = closeErr
		}
		if copyErr == nil && trailing != 0 {
			copyErr = NewError(ErrorCodeArtifactCorrupt, "tdba1.read", "trailing bytes after compressed artifact payload", false)
		}
	}
	if copyErr != nil {
		if IsCode(copyErr, ErrorCodeArtifactCorrupt) || IsCode(copyErr, ErrorCodeArtifactFormatUnsupported) || IsCode(copyErr, ErrorCodeCancelled) || IsCode(copyErr, ErrorCodeDeadlineExceeded) {
			return nil, copyErr
		}
		return nil, WrapError(ErrorCodeArtifactCorrupt, "tdba1.read", "artifact payload verification failed", false, copyErr)
	}
	if options.MaxPayloadBytes > 0 && measured.n > options.MaxPayloadBytes {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.read", "artifact plaintext exceeds configured bound", false)
	}
	if measured.n != manifest.PayloadByteLength {
		return nil, NewError(ErrorCodeArtifactCorrupt, "tdba1.read", "artifact plaintext length does not match manifest", false)
	}
	digest := hex.EncodeToString(payloadHash.Sum(nil))
	if manifest.Encryption == nil {
		if manifest.PayloadSha256 == nil || *manifest.PayloadSha256 != digest {
			return nil, NewError(ErrorCodeArtifactCorrupt, "tdba1.read", "artifact plaintext digest does not match manifest", false)
		}
	}
	if err := ContextError("tdba1.read", ctx.Err()); err != nil {
		return nil, err
	}
	return &EnvelopeReadResult{Manifest: *manifest, PayloadByteLength: measured.n, PayloadSha256: digest}, nil
}

func parseEnvelopeManifestHeader(header []byte) (*TenantArtifactManifest, error) {
	root, err := parseJSONValueTree(header)
	if err != nil {
		return nil, WrapError(ErrorCodeArtifactCorrupt, "tdba1.read", "artifact header is not valid canonical JSON", false, err)
	}
	canonical, err := MarshalCanonical(root)
	if err != nil {
		return nil, WrapError(ErrorCodeArtifactCorrupt, "tdba1.read", "artifact header is not valid canonical JSON", false, err)
	}
	if !bytes.Equal(canonical, header) {
		return nil, NewError(ErrorCodeArtifactCorrupt, "tdba1.read", "artifact header is valid JSON but not canonical", false)
	}
	obj, ok := root.(map[string]any)
	if !ok {
		return nil, NewError(ErrorCodeArtifactCorrupt, "tdba1.read", "artifact header is not a JSON object", false)
	}
	if _, exists := obj["storedByteLength"]; exists {
		return nil, NewError(ErrorCodeArtifactCorrupt, "tdba1.read", "artifact header must not contain storedByteLength", false)
	}
	if _, exists := obj["storedSha256"]; exists {
		return nil, NewError(ErrorCodeArtifactCorrupt, "tdba1.read", "artifact header must not contain storedSha256", false)
	}
	obj["storedByteLength"] = "0"
	obj["storedSha256"] = ""
	// Decode through a methodless manifest mirror so schema/type validation is
	// classified as ARTIFACT_CORRUPT, then apply semantic format validation
	// separately as ARTIFACT_FORMAT_UNSUPPORTED. This matches the two-stage
	// header codec/validator boundary in the TypeScript binding.
	type manifestSchema TenantArtifactManifest
	var decoded manifestSchema
	if err := decodeCanonicalValue(obj, reflect.ValueOf(&decoded).Elem(), "$"); err != nil {
		return nil, WrapError(ErrorCodeArtifactCorrupt, "tdba1.read", "artifact header violates manifest schema", false, err)
	}
	manifest := TenantArtifactManifest(decoded)
	if manifest.FormatVersion != TDBA1Version || manifest.Envelope != ArtifactEnvelopeTDBA1 {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.read", "unsupported artifact format version or envelope", false)
	}
	if err := manifest.ValidateHeader(); err != nil {
		return nil, WrapError(ErrorCodeArtifactFormatUnsupported, "tdba1.read", "artifact header violates tdba1 format invariants", false, err)
	}
	return &manifest, nil
}

func envelopeReadDataKey(ctx context.Context, encryption *ArtifactEncryption, options EnvelopeReadOptions) ([]byte, error) {
	if len(options.DataKey) != 0 {
		if len(options.DataKey) != 32 {
			return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.read", "AES-256-GCM data key must be 32 bytes", false)
		}
		return append([]byte(nil), options.DataKey...), nil
	}
	if options.KeyProvider == nil {
		return nil, NewError(ErrorCodeArtifactAccessDenied, "tdba1.read", "artifact decryption requires a key provider", false)
	}
	wrapped, err := base64.RawURLEncoding.DecodeString(encryption.WrappedDataKey)
	if err != nil {
		return nil, WrapError(ErrorCodeArtifactCorrupt, "tdba1.read", "artifact wrapped data key is invalid", false, err)
	}
	return options.KeyProvider.UnwrapDataKey(ctx, encryption.KeyId, wrapped)
}

// ReadEnvelopeHeader consumes and validates exactly the tdba1 magic, uint32be
// header length, and canonical manifest header from r. Payload bytes remain
// unread. This is a transport/catalog operation only; it does not authenticate
// or validate the payload stream.
func ReadEnvelopeHeader(r io.Reader) (*TenantArtifactManifest, error) {
	if r == nil {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.header", "nil artifact stream", false)
	}
	magic := make([]byte, len(TDBA1Magic))
	if _, err := io.ReadFull(r, magic); err != nil {
		return nil, WrapError(ErrorCodeArtifactCorrupt, "tdba1.header", "truncated artifact envelope magic", false, err)
	}
	if string(magic) != TDBA1Magic {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.header", "unsupported artifact envelope magic", false)
	}
	var lengthBytes [4]byte
	if _, err := io.ReadFull(r, lengthBytes[:]); err != nil {
		return nil, WrapError(ErrorCodeArtifactCorrupt, "tdba1.header", "truncated artifact header length", false, err)
	}
	headerLength := binary.BigEndian.Uint32(lengthBytes[:])
	if headerLength == 0 || headerLength > MaxTDBA1HeaderBytes {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.header", "artifact header length outside accepted bounds", false)
	}
	header := make([]byte, int(headerLength))
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, WrapError(ErrorCodeArtifactCorrupt, "tdba1.header", "truncated artifact canonical header", false, err)
	}
	return parseEnvelopeManifestHeader(header)
}
