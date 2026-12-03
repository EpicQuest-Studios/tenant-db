package core

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
)

// LocalKeyProvider is a small process-local KeyProvider suitable for embedded
// deployments, tests, and deterministic local artifact custody. Key-encryption
// keys are exactly 32 bytes and are zeroed when destroyed. Wrapped data keys use
// AES-256-GCM with a fresh random 96-bit nonce; the nonce is prepended to the
// wrapped ciphertext in the bytes returned by WrapDataKey. This wrapping format
// is intentionally a binding-local key-custody encoding: the tdba1 envelope is
// unaffected and remains cross-language canonical.
type LocalKeyProvider struct {
	mu   sync.Mutex
	keys map[string]*localKeyState
}

type localKeyState struct {
	material []byte
	state    KeyState
}

var tdkw1Magic = []byte("TDKW1")

func validWrapKeyID(keyID string) bool {
	if keyID == "" || len(keyID) > 160 || strings.Contains(keyID, "..") {
		return false
	}
	for _, r := range keyID {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '_' || r == '/' || r == '-' {
			continue
		}
		return false
	}
	return true
}

func validateWrapKeyID(keyID string) error {
	if !validWrapKeyID(keyID) {
		return NewError(ErrorCodeArtifactAccessDenied, "keyprovider.keyid", "keyId is not a safe opaque key-custody reference", false)
	}
	return nil
}

func wrappingKey(masterKey []byte, keyID string) []byte {
	h := hmac.New(sha256.New, masterKey)
	_, _ = h.Write([]byte("tenant-db-key-wrap-v1\x00"))
	_, _ = h.Write([]byte(keyID))
	return h.Sum(nil)
}

func validateDataKeyLength(plaintextDataKey []byte) error {
	if len(plaintextDataKey) != 32 {
		return NewError(ErrorCodeArtifactFormatUnsupported, "keyprovider.wrap", "AES-256-GCM data keys must be exactly 32 bytes", false)
	}
	return nil
}

func encodeTDKW1(nonce, ciphertext, tag []byte) []byte {
	out := make([]byte, 0, len(tdkw1Magic)+len(nonce)+len(ciphertext)+len(tag))
	out = append(out, tdkw1Magic...)
	out = append(out, nonce...)
	out = append(out, ciphertext...)
	out = append(out, tag...)
	return out
}

func decodeTDKW1(wrapped []byte) (nonce, ciphertext, tag []byte, err error) {
	if len(wrapped) != len(tdkw1Magic)+12+32+16 {
		return nil, nil, nil, NewError(ErrorCodeArtifactCorrupt, "keyprovider.unwrap", "wrapped data key is malformed", false)
	}
	for i, b := range tdkw1Magic {
		if wrapped[i] != b {
			return nil, nil, nil, NewError(ErrorCodeArtifactCorrupt, "keyprovider.unwrap", "wrapped data key is malformed", false)
		}
	}
	nonce = wrapped[len(tdkw1Magic) : len(tdkw1Magic)+12]
	ciphertext = wrapped[len(tdkw1Magic)+12 : len(wrapped)-16]
	tag = wrapped[len(wrapped)-16:]
	return nonce, ciphertext, tag, nil
}

func sealTDKW1(masterKey []byte, keyID string, plaintextDataKey, nonce []byte) ([]byte, error) {
	key := wrappingKey(masterKey, keyID)
	defer clearBytes(key)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	sealed := aead.Seal(nil, nonce, plaintextDataKey, []byte(keyID))
	ciphertext := sealed[:len(sealed)-aead.Overhead()]
	tag := sealed[len(sealed)-aead.Overhead():]
	return encodeTDKW1(nonce, ciphertext, tag), nil
}

func openTDKW1(masterKey []byte, keyID string, wrappedDataKey []byte, op string) ([]byte, error) {
	nonce, ciphertext, tag, err := decodeTDKW1(wrappedDataKey)
	if err != nil {
		return nil, err
	}
	key := wrappingKey(masterKey, keyID)
	defer clearBytes(key)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	combined := append(append([]byte(nil), ciphertext...), tag...)
	plaintext, err := aead.Open(nil, nonce, combined, []byte(keyID))
	if err != nil {
		return nil, NewError(ErrorCodeArtifactCorrupt, op, "wrapped data key authentication failed", false)
	}
	if len(plaintext) != 32 {
		clearBytes(plaintext)
		return nil, NewError(ErrorCodeArtifactCorrupt, op, "unwrapped data key length is invalid", false)
	}
	return plaintext, nil
}

// NewLocalKeyProvider constructs a provider from independent 32-byte
// key-encryption keys. The input slices are copied; callers remain responsible
// for zeroing their own key material when appropriate.
func NewLocalKeyProvider(keys map[string][]byte) (*LocalKeyProvider, error) {
	if len(keys) == 0 {
		return nil, fmt.Errorf("local key provider requires at least one key")
	}
	provider := &LocalKeyProvider{keys: make(map[string]*localKeyState, len(keys))}
	for keyID, material := range keys {
		if !validWrapKeyID(keyID) {
			return nil, fmt.Errorf("key id is not a safe opaque key-custody reference")
		}
		if len(material) != 32 {
			return nil, fmt.Errorf("local key-encryption key must be 32 bytes")
		}
		copyOfKey := append([]byte(nil), material...)
		provider.keys[keyID] = &localKeyState{material: copyOfKey, state: KeyStateActive}
	}
	return provider, nil
}

func keyProviderContextError(op string, ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return ContextError(op, ctx.Err())
}

func (p *LocalKeyProvider) keyForWrap(ctx context.Context, keyID string) ([]byte, error) {
	if err := keyProviderContextError("keyprovider.wrap", ctx); err != nil {
		return nil, err
	}
	if p == nil {
		return nil, NewError(ErrorCodeArtifactAccessDenied, "keyprovider.wrap", "key provider is not configured", false)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.keys[keyID]
	if entry == nil || entry.state == KeyStateDestroyed {
		return nil, NewError(ErrorCodeArtifactAccessDenied, "keyprovider.wrap", "artifact encryption key is unavailable", false)
	}
	if entry.state != KeyStateActive && entry.state != KeyStateRotating {
		return nil, NewError(ErrorCodeArtifactAccessDenied, "keyprovider.wrap", "artifact encryption key is not active", false)
	}
	return append([]byte(nil), entry.material...), nil
}

func (p *LocalKeyProvider) keyForUnwrap(ctx context.Context, keyID string) ([]byte, error) {
	if err := keyProviderContextError("keyprovider.unwrap", ctx); err != nil {
		return nil, err
	}
	if p == nil {
		return nil, NewError(ErrorCodeArtifactAccessDenied, "keyprovider.unwrap", "key provider is not configured", false)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.keys[keyID]
	if entry == nil || entry.state == KeyStateDestroyed {
		return nil, NewError(ErrorCodeArtifactAccessDenied, "keyprovider.unwrap", "artifact encryption key is unavailable or destroyed", false)
	}
	return append([]byte(nil), entry.material...), nil
}

// WrapDataKey encrypts plaintextDataKey into TDKW1 with a fresh random nonce.
// The temporary key-encryption-key copy is zeroed before return.
func (p *LocalKeyProvider) WrapDataKey(ctx context.Context, keyID string, plaintextDataKey []byte) ([]byte, error) {
	if err := validateDataKeyLength(plaintextDataKey); err != nil {
		return nil, err
	}
	master, err := p.keyForWrap(ctx, keyID)
	if err != nil {
		return nil, err
	}
	defer clearBytes(master)
	nonce := make([]byte, 12)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return sealTDKW1(master, keyID, plaintextDataKey, nonce)
}

// UnwrapDataKey authenticates and opens the cross-language TDKW1 envelope.
func (p *LocalKeyProvider) UnwrapDataKey(ctx context.Context, keyID string, wrappedDataKey []byte) ([]byte, error) {
	master, err := p.keyForUnwrap(ctx, keyID)
	if err != nil {
		return nil, err
	}
	defer clearBytes(master)
	return openTDKW1(master, keyID, wrappedDataKey, "keyprovider.unwrap")
}

func (p *LocalKeyProvider) GetKeyState(ctx context.Context, keyID string) (KeyState, error) {
	if err := keyProviderContextError("keyprovider.state", ctx); err != nil {
		return "", err
	}
	if p == nil {
		return "", NewError(ErrorCodeArtifactAccessDenied, "keyprovider.state", "key provider is not configured", false)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.keys[keyID]
	if entry == nil {
		return "", NewError(ErrorCodeArtifactAccessDenied, "keyprovider.state", "artifact key is unknown", false)
	}
	return entry.state, nil
}

// DestroyKey destroys local key material and records the destruction state.
// It is artifact/key custody evidence only; because v1 active databases are not
// per-tenant encrypted, this is never represented as complete tenant erasure.
func (p *LocalKeyProvider) DestroyKey(ctx context.Context, keyID string, evidence JSONObject) (*KeyDestructionReceipt, error) {
	if err := keyProviderContextError("keyprovider.destroy", ctx); err != nil {
		return nil, err
	}
	if p == nil {
		return nil, NewError(ErrorCodeArtifactAccessDenied, "keyprovider.destroy", "key provider is not configured", false)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.keys[keyID]
	if entry == nil {
		return nil, NewError(ErrorCodeArtifactAccessDenied, "keyprovider.destroy", "artifact key is unknown", false)
	}
	if entry.state != KeyStateDestroyed {
		clearBytes(entry.material)
		entry.material = nil
		entry.state = KeyStateDestroyed
	}
	return &KeyDestructionReceipt{KeyId: keyID, Destroyed: true, Evidence: evidence}, nil
}

// DeterministicKeyProvider is a conformance/fixture KeyProvider. It derives a
// distinct 256-bit KEK with the same HMAC key-ID derivation as the local provider
// and uses an HMAC nonce derived from the plaintext data key so identical fixture
// inputs produce identical wrapped bytes. Production callers must use random
// wrapping (for example LocalKeyProvider) or an external KMS adapter.
type DeterministicKeyProvider struct {
	seed    []byte
	mu      sync.Mutex
	destroy map[string]bool
}

func NewDeterministicKeyProvider(seed []byte) (*DeterministicKeyProvider, error) {
	if len(seed) != 32 {
		return nil, fmt.Errorf("deterministic key provider seed must be exactly 32 bytes")
	}
	return &DeterministicKeyProvider{seed: append([]byte(nil), seed...), destroy: make(map[string]bool)}, nil
}

func (p *DeterministicKeyProvider) derived(keyID string) ([]byte, error) {
	if p == nil || len(p.seed) == 0 || !validWrapKeyID(keyID) {
		return nil, errors.New("deterministic key provider is not configured")
	}
	return wrappingKey(p.seed, keyID), nil
}

func (p *DeterministicKeyProvider) checkLive(ctx context.Context, keyID, op string) error {
	if err := keyProviderContextError(op, ctx); err != nil {
		return err
	}
	p.mu.Lock()
	destroyed := p.destroy[keyID]
	p.mu.Unlock()
	if destroyed {
		return NewError(ErrorCodeArtifactAccessDenied, op, "artifact encryption key is unavailable or destroyed", false)
	}
	return nil
}

func (p *DeterministicKeyProvider) WrapDataKey(ctx context.Context, keyID string, plaintextDataKey []byte) ([]byte, error) {
	op := "keyprovider.deterministic.wrap"
	if err := p.checkLive(ctx, keyID, op); err != nil {
		return nil, err
	}
	if err := validateDataKeyLength(plaintextDataKey); err != nil {
		return nil, err
	}
	kek, err := p.derived(keyID)
	if err != nil {
		return nil, err
	}
	defer clearBytes(kek)
	nonceDigest := hmac.New(sha256.New, kek)
	_, _ = nonceDigest.Write(plaintextDataKey)
	nonce := nonceDigest.Sum(nil)[:12]
	// p.derived already applies the cross-language per-key HMAC. sealTDKW1 expects
	// the master key, so perform the AEAD directly with the derived wrapping key.
	block, err := aes.NewCipher(kek)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	sealed := aead.Seal(nil, nonce, plaintextDataKey, []byte(keyID))
	return encodeTDKW1(nonce, sealed[:len(sealed)-aead.Overhead()], sealed[len(sealed)-aead.Overhead():]), nil
}

func (p *DeterministicKeyProvider) UnwrapDataKey(ctx context.Context, keyID string, wrappedDataKey []byte) ([]byte, error) {
	op := "keyprovider.deterministic.unwrap"
	if err := p.checkLive(ctx, keyID, op); err != nil {
		return nil, err
	}
	kek, err := p.derived(keyID)
	if err != nil {
		return nil, err
	}
	defer clearBytes(kek)
	nonce, ciphertext, tag, err := decodeTDKW1(wrappedDataKey)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(kek)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	combined := append(append([]byte(nil), ciphertext...), tag...)
	plaintext, err := aead.Open(nil, nonce, combined, []byte(keyID))
	if err != nil {
		return nil, NewError(ErrorCodeArtifactCorrupt, op, "wrapped data key authentication failed", false)
	}
	if len(plaintext) != 32 {
		clearBytes(plaintext)
		return nil, NewError(ErrorCodeArtifactCorrupt, op, "unwrapped data key length is invalid", false)
	}
	return plaintext, nil
}

func (p *DeterministicKeyProvider) GetKeyState(ctx context.Context, keyID string) (KeyState, error) {
	if err := keyProviderContextError("keyprovider.deterministic.state", ctx); err != nil {
		return "", err
	}
	p.mu.Lock()
	destroyed := p.destroy[keyID]
	p.mu.Unlock()
	if destroyed {
		return KeyStateDestroyed, nil
	}
	return KeyStateActive, nil
}

func (p *DeterministicKeyProvider) DestroyKey(ctx context.Context, keyID string, evidence JSONObject) (*KeyDestructionReceipt, error) {
	if err := keyProviderContextError("keyprovider.deterministic.destroy", ctx); err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.destroy[keyID] = true
	p.mu.Unlock()
	return &KeyDestructionReceipt{KeyId: keyID, Destroyed: true, Evidence: evidence}, nil
}
