package transfer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// LocalFSConfig configures the required local filesystem artifact transport.
// Artifacts are addressed only by random artifact IDs; raw TenantId is never a
// path segment or object key.
type LocalFSConfig struct {
	Root string
}

// LocalFSTransferTransport implements immutable artifact publication with
// temporary files, fsync, no-overwrite atomic rename, independent digest
// verification, and deletion receipts. It is suitable for embedded and
// same-machine profiles; it is not a multi-machine disaster-recovery domain.
type LocalFSTransferTransport struct {
	root string
}

func NewLocalFSTransferTransport(ctx context.Context, cfg LocalFSConfig) (*LocalFSTransferTransport, error) {
	EnsureZstdCodec()
	if strings.TrimSpace(cfg.Root) == "" {
		return nil, fmt.Errorf("artifact transport root must not be empty")
	}
	abs, err := filepath.Abs(cfg.Root)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(abs, "artifacts"), 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(abs, "tmp"), 0o700); err != nil {
		return nil, err
	}
	_ = os.Chmod(abs, 0o700)
	_ = os.Chmod(filepath.Join(abs, "artifacts"), 0o700)
	_ = os.Chmod(filepath.Join(abs, "tmp"), 0o700)
	if err := core.ContextError("transfer.localfs.open", contextOrBackground(ctx).Err()); err != nil {
		return nil, err
	}
	return &LocalFSTransferTransport{root: filepath.Clean(abs)}, nil
}

func contextOrBackground(ctx context.Context) context.Context {
	if ctx != nil {
		return ctx
	}
	return context.Background()
}

func (t *LocalFSTransferTransport) artifactRelativePath(id core.ArtifactId) (string, error) {
	if err := id.Validate(); err != nil {
		return "", err
	}
	return filepath.Join("artifacts", string(id)+".tdba"), nil
}

// LocatorForArtifact returns the stable local-fs locator for one random
// artifact ID. It contains no tenant identity.
func (t *LocalFSTransferTransport) LocatorForArtifact(id core.ArtifactId) (core.ArtifactLocator, error) {
	rel, err := t.artifactRelativePath(id)
	if err != nil {
		return nil, err
	}
	return core.ArtifactLocator{"transport": "local-fs", "artifactId": string(id), "path": filepath.ToSlash(rel)}, nil
}

func locatorArtifactID(locator core.ArtifactLocator) (core.ArtifactId, error) {
	value, ok := locator["artifactId"].(string)
	if !ok || value == "" {
		return "", fmt.Errorf("local-fs artifact locator lacks artifactId")
	}
	id := core.ArtifactId(value)
	if err := id.Validate(); err != nil {
		return "", err
	}
	return id, nil
}

func (t *LocalFSTransferTransport) pathForLocator(locator core.ArtifactLocator) (string, error) {
	if scheme, _ := locator["transport"].(string); scheme != "local-fs" {
		return "", fmt.Errorf("artifact locator is not local-fs")
	}
	id, err := locatorArtifactID(locator)
	if err != nil {
		return "", err
	}
	rel, err := t.artifactRelativePath(id)
	if err != nil {
		return "", err
	}
	if encoded, _ := locator["path"].(string); encoded != "" && encoded != filepath.ToSlash(rel) {
		return "", fmt.Errorf("local-fs artifact locator path does not match artifact id")
	}
	path := filepath.Join(t.root, rel)
	if filepath.Clean(path) != path || !strings.HasPrefix(path, t.root+string(os.PathSeparator)) {
		return "", fmt.Errorf("artifact path escapes transport root")
	}
	return path, nil
}

func fsyncFileAndDir(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	if closeErr != nil {
		return closeErr
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	syncErr = d.Sync()
	closeErr = d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func fsyncDirectory(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// PutArtifact stores one immutable complete tdba1 envelope. Publication is a
// no-overwrite rename; if the artifact already exists, its complete bytes must
// match the incoming bytes exactly for idempotent recovery, otherwise the put
// fails closed.
func (t *LocalFSTransferTransport) PutArtifact(ctx context.Context, manifest core.TenantArtifactManifest, stream io.Reader) (core.ArtifactLocator, error) {
	ctx = contextOrBackground(ctx)
	if stream == nil {
		return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, "transfer.localfs.put", "nil artifact stream", false)
	}
	locator, err := t.LocatorForArtifact(manifest.ArtifactId)
	if err != nil {
		return nil, err
	}
	final, err := t.pathForLocator(locator)
	if err != nil {
		return nil, err
	}
	tmp, err := os.CreateTemp(filepath.Join(t.root, "tmp"), string(manifest.ArtifactId)+"-put-*")
	if err != nil {
		return nil, err
	}
	tmpName := tmp.Name()
	h := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(tmp, h), stream)
	syncErr := tmp.Sync()
	closeErr := tmp.Close()
	if copyErr != nil || syncErr != nil || closeErr != nil {
		_ = os.Remove(tmpName)
		return nil, errors.Join(copyErr, syncErr, closeErr)
	}
	digest := hex.EncodeToString(h.Sum(nil))
	if manifest.StoredByteLength != 0 && n != manifest.StoredByteLength {
		_ = os.Remove(tmpName)
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, "transfer.localfs.put", "artifact byte length does not match manifest", false)
	}
	if manifest.StoredSha256 != "" && digest != manifest.StoredSha256 {
		_ = os.Remove(tmpName)
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, "transfer.localfs.put", "artifact digest does not match manifest", false)
	}
	if err := os.MkdirAll(filepath.Dir(final), 0o700); err != nil {
		_ = os.Remove(tmpName)
		return nil, err
	}
	if err := os.Link(tmpName, final); err != nil {
		if os.IsExist(err) {
			existingDigest, existingLength, readErr := fileSHA256(final)
			if readErr == nil && existingDigest == digest && existingLength == n {
				_ = os.Remove(tmpName)
				return locator, nil
			}
			_ = os.Remove(tmpName)
			return nil, core.NewError(core.ErrorCodeArtifactCorrupt, "transfer.localfs.put", "artifact id is already occupied by different bytes", false)
		}
		_ = os.Remove(tmpName)
		return nil, err
	}
	_ = os.Remove(tmpName)
	_ = os.Chmod(final, 0o600)
	// Persist transport-local digest evidence beside the immutable object. This is
	// control evidence, not part of the artifact byte stream, and lets later
	// verification detect ciphertext corruption even when encryption correctly
	// hides the plaintext digest from the tdba1 header.
	sidecar := final + ".sha256"
	if err := os.WriteFile(sidecar, []byte(fmt.Sprintf("%d %s\n", n, digest)), 0o600); err != nil {
		return nil, err
	}
	if err := fsyncFileAndDir(final); err != nil {
		return nil, err
	}
	if err := fsyncFileAndDir(sidecar); err != nil {
		return nil, err
	}
	return locator, nil
}

// PurgeIncompleteArtifacts removes abandoned local put-staging files whose
// modification time is at least maxAge older than now. Files newer than the
// cutoff may belong to an in-flight publication and are deliberately retained.
// It returns the number of staging files removed.
func (t *LocalFSTransferTransport) PurgeIncompleteArtifacts(nowMilliseconds, maxAgeMilliseconds int64) int {
	if nowMilliseconds <= 0 {
		nowMilliseconds = time.Now().UnixMilli()
	}
	if maxAgeMilliseconds < 0 {
		maxAgeMilliseconds = 0
	}
	cutoff := time.UnixMilli(nowMilliseconds).Add(-time.Duration(maxAgeMilliseconds) * time.Millisecond)
	entries, err := os.ReadDir(filepath.Join(t.root, "tmp"))
	if err != nil {
		return 0
	}
	purged := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.Contains(entry.Name(), "-put-") {
			continue
		}
		path := filepath.Join(t.root, "tmp", entry.Name())
		info, err := entry.Info()
		if err != nil {
			continue
		}
		if !info.ModTime().Before(cutoff) && !info.ModTime().Equal(cutoff) {
			continue
		}
		if err := os.Remove(path); err == nil {
			purged++
		}
	}
	return purged
}

func fileSHA256(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// GetArtifact returns the validated header manifest plus a stream positioned
// at the beginning of the complete envelope. Payload authentication remains the
// consumer's responsibility through core.ReadEnvelope.
func (t *LocalFSTransferTransport) GetArtifact(ctx context.Context, locator core.ArtifactLocator) (*core.TenantArtifactManifest, io.ReadCloser, error) {
	if err := core.ContextError("transfer.localfs.get", contextOrBackground(ctx).Err()); err != nil {
		return nil, nil, err
	}
	path, err := t.pathForLocator(locator)
	if err != nil {
		return nil, nil, err
	}
	headerFile, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil, core.NewError(core.ErrorCodeArtifactNotFound, "transfer.localfs.get", "artifact object not found", false)
		}
		return nil, nil, err
	}
	manifest, headerErr := core.ReadEnvelopeHeader(headerFile)
	headerClose := headerFile.Close()
	if headerErr != nil {
		return nil, nil, errors.Join(headerErr, headerClose)
	}
	stream, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	return manifest, stream, nil
}

// VerifyArtifact independently measures the complete immutable envelope bytes
// and compares those measurements with catalog/expected manifest metadata.
func (t *LocalFSTransferTransport) VerifyArtifact(ctx context.Context, locator core.ArtifactLocator, expected core.TenantArtifactManifest) (*core.ArtifactVerificationResult, error) {
	if err := core.ContextError("transfer.localfs.verify", contextOrBackground(ctx).Err()); err != nil {
		return nil, err
	}
	path, err := t.pathForLocator(locator)
	if err != nil {
		return nil, err
	}
	digest, length, err := fileSHA256(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, core.NewError(core.ErrorCodeArtifactNotFound, "transfer.localfs.verify", "artifact object not found", false)
		}
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	manifest, readErr := core.ReadEnvelopeHeader(f)
	closeErr := f.Close()
	if readErr != nil {
		return nil, errors.Join(readErr, closeErr)
	}
	manifestDigest, err := core.ManifestHeaderSha256(*manifest)
	if err != nil {
		return nil, err
	}
	verified := manifest.ArtifactId == expected.ArtifactId && length == expected.StoredByteLength && digest == expected.StoredSha256
	result := &core.ArtifactVerificationResult{
		Verified: verified, StoredByteLength: length, StoredSha256: digest,
		ManifestSha256:       manifestDigest,
		VerificationEvidence: core.JSONObject{"checkedAt": time.Now().UTC().Format("2006-01-02T15:04:05.000Z"), "envelopeDigest": digest},
	}
	if manifest.PayloadSha256 != nil {
		payloadDigest := *manifest.PayloadSha256
		result.PayloadSha256 = &payloadDigest
	}
	result.PayloadByteLength = &manifest.PayloadByteLength
	if !verified {
		return result, core.NewError(core.ErrorCodeArtifactCorrupt, "transfer.localfs.verify", "artifact bytes do not match catalog evidence", false)
	}
	return result, nil
}

// DeleteArtifact removes the immutable object plus same-artifact incomplete
// local staging files. A legal hold produces an explicit blocked receipt.
func (t *LocalFSTransferTransport) DeleteArtifact(ctx context.Context, locator core.ArtifactLocator, request core.ArtifactDeletionRequest) (*core.ArtifactDeletionReceipt, error) {
	if err := core.FireCrashFaultPoint("transfer.deleteArtifact.before"); err != nil {
		return nil, err
	}
	if err := core.ContextError("transfer.localfs.delete", contextOrBackground(ctx).Err()); err != nil {
		return nil, err
	}
	if request.LegalHoldId != nil && *request.LegalHoldId != "" {
		return &core.ArtifactDeletionReceipt{Deleted: false, Blocked: true, BlockReason: "legal-hold-active", Evidence: request.Evidence}, core.NewError(core.ErrorCodeLegalHoldActive, "transfer.localfs.delete", "artifact deletion is blocked by legal hold", false)
	}
	path, err := t.pathForLocator(locator)
	if err != nil {
		return nil, err
	}
	_, length, statErr := fileSHA256(path)
	if statErr != nil && !os.IsNotExist(statErr) {
		return nil, statErr
	}
	missing := os.IsNotExist(statErr)
	if !missing {
		if err := os.Remove(path); err != nil {
			return nil, err
		}
		_ = os.Remove(path + ".sha256")
		if err := fsyncDirectory(filepath.Dir(path)); err != nil {
			return nil, err
		}
	}
	// Incomplete staging files for this artifact are operation-owned waste, not
	// immutable object versions. Remove only files carrying the random artifact ID.
	id, _ := locatorArtifactID(locator)
	matches, _ := filepath.Glob(filepath.Join(t.root, "tmp", string(id)+"-put-*"))
	for _, match := range matches {
		_ = os.Remove(match)
	}
	return &core.ArtifactDeletionReceipt{
		Deleted: !missing, Blocked: false, DeletedBytes: length,
		Evidence: core.JSONObject{"backend": "local-fs", "incompleteStagingRemoved": len(matches)},
	}, nil
}
