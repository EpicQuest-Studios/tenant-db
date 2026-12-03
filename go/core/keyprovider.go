package core

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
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

// NewLocalKeyProvider constructs a provider from independent 32-byte
// key-encryption keys. The input slices are copied; callers remain responsible
// for zeroing their own key material when appropriate.
func NewLocalKeyProvider(keys map[string][]byte) (*LocalKeyProvider, error) {
	if len(keys) == 0 {
		return nil, fmt.Errorf("local key provider requires at least one key")
	}
	provider := &LocalKeyProvider{keys: make(map[string]*localKeyState, len(keys))}
	for keyID, material := range keys {
		if keyID == "" {
			return nil, fmt.Errorf("key id must not be empty")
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

// WrapDataKey encrypts plaintextDataKey as nonce || ciphertext || tag. The
// plaintext input is copied before use and the temporary key-encryption-key copy
// is zeroed before return.
func (p *LocalKeyProvider) WrapDataKey(ctx context.Context, keyID string, plaintextDataKey []byte) ([]byte, error) {
	if len(plaintextDataKey) == 0 {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "keyprovider.wrap", "plaintext data key must not be empty", false)
	}
	kek, err := p.keyForWrap(ctx, keyID)
	if err != nil {
		return nil, err
	}
	defer clearBytes(kek)
	block, err := aes.NewCipher(kek)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	sealed := aead.Seal(nil, nonce, plaintextDataKey, []byte(keyID))
	out := append(nonce, sealed...)
	return out, nil
}

// UnwrapDataKey reverses the local nonce-prefixed AES-GCM wrapping format.
func (p *LocalKeyProvider) UnwrapDataKey(ctx context.Context, keyID string, wrappedDataKey []byte) ([]byte, error) {
	kek, err := p.keyForUnwrap(ctx, keyID)
	if err != nil {
		return nil, err
	}
	defer clearBytes(kek)
	block, err := aes.NewCipher(kek)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if len(wrappedDataKey) < aead.NonceSize()+aead.Overhead()+1 {
		return nil, NewError(ErrorCodeArtifactCorrupt, "keyprovider.unwrap", "wrapped data key is truncated", false)
	}
	nonce := wrappedDataKey[:aead.NonceSize()]
	ciphertext := wrappedDataKey[aead.NonceSize():]
	plaintext, err := aead.Open(nil, nonce, ciphertext, []byte(keyID))
	if err != nil {
		return nil, NewError(ErrorCodeArtifactCorrupt, "keyprovider.unwrap", "wrapped data key authentication failed", false)
	}
	return plaintext, nil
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
// distinct 32-bit-strength-independent 256-bit KEK from SHA-256(seed, keyID)
// and uses a nonce derived from the plaintext data key so identical fixture
// inputs produce identical wrapped bytes. Production callers must use random
// wrapping (for example LocalKeyProvider) or an external KMS adapter.
type DeterministicKeyProvider struct {
	seed    []byte
	mu      sync.Mutex
	destroy map[string]bool
}

func NewDeterministicKeyProvider(seed []byte) (*DeterministicKeyProvider, error) {
	if len(seed) < 16 {
		return nil, fmt.Errorf("deterministic key provider seed must contain at least 16 bytes")
	}
	return &DeterministicKeyProvider{seed: append([]byte(nil), seed...), destroy: make(map[string]bool)}, nil
}

func (p *DeterministicKeyProvider) derived(keyID string) ([]byte, error) {
	if p == nil || len(p.seed) == 0 || keyID == "" {
		return nil, errors.New("deterministic key provider is not configured")
	}
	h := sha256.New()
	_, _ = h.Write(p.seed)
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(keyID))
	return h.Sum(nil), nil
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
	if len(plaintextDataKey) == 0 {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, op, "plaintext data key must not be empty", false)
	}
	kek, err := p.derived(keyID)
	if err != nil {
		return nil, err
	}
	defer clearBytes(kek)
	nonceInput := sha256.New()
	_, _ = nonceInput.Write(kek)
	_, _ = nonceInput.Write([]byte{1})
	_, _ = nonceInput.Write(plaintextDataKey)
	nonceDigest := nonceInput.Sum(nil)
	block, err := aes.NewCipher(kek)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	sealed := aead.Seal(nil, nonceDigest[:aead.NonceSize()], plaintextDataKey, []byte(keyID))
	return append(nonceDigest[:aead.NonceSize()], sealed...), nil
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
	block, err := aes.NewCipher(kek)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if len(wrappedDataKey) < aead.NonceSize()+aead.Overhead()+1 {
		return nil, NewError(ErrorCodeArtifactCorrupt, op, "wrapped data key is truncated", false)
	}
	plaintext, err := aead.Open(nil, wrappedDataKey[:aead.NonceSize()], wrappedDataKey[aead.NonceSize():], []byte(keyID))
	if err != nil {
		return nil, NewError(ErrorCodeArtifactCorrupt, op, "wrapped data key authentication failed", false)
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
