package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// ObjectVersion is versioned object-store evidence. VersionId may be empty on
// non-versioned backends; DeleteMarker models S3-style delete markers.
type ObjectVersion struct {
	Key          string    `json:"key"`
	VersionId    string    `json:"versionId,omitempty"`
	ByteLength   int64     `json:"byteLength"`
	Sha256       string    `json:"sha256,omitempty"`
	LastModified time.Time `json:"lastModified"`
	DeleteMarker bool      `json:"deleteMarker,omitempty"`
}

type MultipartPart struct {
	PartNumber int    `json:"partNumber"`
	ETag       string `json:"etag"`
	ByteLength int64  `json:"byteLength"`
}

type MultipartUpload struct {
	Key         string    `json:"key"`
	UploadId    string    `json:"uploadId"`
	InitiatedAt time.Time `json:"initiatedAt"`
	ArtifactId  string    `json:"artifactId,omitempty"`
}

// ObjectStoreBackend is the narrow versioned object-store boundary used by the
// portable object transport. Implementations are bound to one bucket/container.
// Bodies are bounded upload chunks; callers of ObjectTransport still stream the
// artifact as a whole without whole-artifact memory materialization.
type ObjectStoreBackend interface {
	Name() string
	PutObject(ctx context.Context, key string, body []byte) (*ObjectVersion, error)
	CopyObject(ctx context.Context, sourceKey, targetKey string, requireAbsent bool) (*ObjectVersion, error)
	GetObject(ctx context.Context, key, versionId string) (io.ReadCloser, *ObjectVersion, error)
	HeadObject(ctx context.Context, key, versionId string) (*ObjectVersion, error)
	ListObjectVersions(ctx context.Context, prefix string) ([]ObjectVersion, error)
	DeleteObjectVersion(ctx context.Context, key, versionId string) error
	CreateMultipartUpload(ctx context.Context, key string) (*MultipartUpload, error)
	UploadPart(ctx context.Context, key, uploadId string, partNumber int, body []byte) (*MultipartPart, error)
	CompleteMultipartUpload(ctx context.Context, key, uploadId string, parts []MultipartPart) (*ObjectVersion, error)
	AbortMultipartUpload(ctx context.Context, key, uploadId string) error
	ListMultipartUploads(ctx context.Context, prefix string) ([]MultipartUpload, error)
}

type ObjectTransportConfig struct {
	Backend  ObjectStoreBackend
	PartSize int
}

// ObjectTransport implements the immutable artifact transport over versioned
// object storage. Artifact IDs are collision-resistant object keys. Bytes are
// uploaded to multipart staging, independently re-read/verified, copied to the
// immutable publication key, verified again, and only then returned for catalog
// transition. Catalog CAS remains the caller's atomic publication authority.
type ObjectTransport struct {
	backend  ObjectStoreBackend
	partSize int
}

func NewObjectTransport(cfg ObjectTransportConfig) (*ObjectTransport, error) {
	if cfg.Backend == nil {
		return nil, fmt.Errorf("object transport backend is required")
	}
	partSize := cfg.PartSize
	if partSize == 0 {
		partSize = 8 << 20
	}
	if partSize < 1024*1024 || partSize > 64<<20 {
		return nil, fmt.Errorf("object transport part size must be in [1MiB,64MiB]")
	}
	return &ObjectTransport{backend: cfg.Backend, partSize: partSize}, nil
}

func objectKey(id core.ArtifactId) (string, error) {
	if err := id.Validate(); err != nil {
		return "", err
	}
	return "artifacts/" + string(id) + ".tdba", nil
}
func manifestKey(id core.ArtifactId) (string, error) {
	if err := id.Validate(); err != nil {
		return "", err
	}
	return "artifacts/" + string(id) + ".manifest.json", nil
}
func stagingPrefix(id core.ArtifactId) string { return "staging/" + string(id) + "/" }

func locatorString(loc core.ArtifactLocator, key string) string {
	v, _ := loc[key].(string)
	return v
}

func (t *ObjectTransport) locator(id core.ArtifactId, key string, version *ObjectVersion, manifestVersion *ObjectVersion) core.ArtifactLocator {
	out := core.ArtifactLocator{"transport": "object-storage", "backend": t.backend.Name(), "artifactId": string(id), "key": key}
	if sidecar, err := manifestKey(id); err == nil {
		out["manifestKey"] = sidecar
	}
	if version != nil && version.VersionId != "" {
		out["versionId"] = version.VersionId
	}
	if manifestVersion != nil && manifestVersion.VersionId != "" {
		out["manifestVersionId"] = manifestVersion.VersionId
	}
	return out
}

func (t *ObjectTransport) keyForLocator(locator core.ArtifactLocator) (string, string, core.ArtifactId, error) {
	if locatorString(locator, "transport") != "object-storage" {
		return "", "", "", fmt.Errorf("artifact locator is not object-storage")
	}
	id := core.ArtifactId(locatorString(locator, "artifactId"))
	if err := id.Validate(); err != nil {
		return "", "", "", err
	}
	key := locatorString(locator, "key")
	expected, err := objectKey(id)
	if err != nil {
		return "", "", "", err
	}
	if key != expected {
		return "", "", "", fmt.Errorf("object artifact key does not match artifact id")
	}
	if supplied := locatorString(locator, "manifestKey"); supplied != "" {
		expectedManifest, err := manifestKey(id)
		if err != nil || supplied != expectedManifest {
			return "", "", "", fmt.Errorf("object manifest key does not match artifact id")
		}
	}
	return key, locatorString(locator, "versionId"), id, nil
}

func readBoundedPart(r io.Reader, size int) ([]byte, error) {
	buf := make([]byte, 0, size)
	tmp := make([]byte, 32*1024)
	for len(buf) < size {
		n, err := r.Read(tmp)
		if n > 0 {
			remaining := size - len(buf)
			if n > remaining {
				return nil, fmt.Errorf("multipart chunk reader over-read")
			}
			buf = append(buf, tmp[:n]...)
		}
		if errors.Is(err, io.EOF) {
			return buf, io.EOF
		}
		if err != nil {
			return buf, err
		}
		if n == 0 {
			return buf, io.ErrUnexpectedEOF
		}
	}
	return buf, nil
}

func hashBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func hashReader(r io.Reader) (string, int64, error) {
	h := sha256.New()
	n, err := io.Copy(h, r)
	return hex.EncodeToString(h.Sum(nil)), n, err
}

// PutArtifact streams through bounded multipart parts. The staging object does
// not exist before multipart completion; the final object is copied only after
// an independent staging re-read matches the catalog-supplied measurements.
func (t *ObjectTransport) PutArtifact(ctx context.Context, manifest core.TenantArtifactManifest, stream io.Reader) (core.ArtifactLocator, error) {
	if stream == nil {
		return nil, core.NewError(core.ErrorCodeArtifactFormatUnsupported, "transfer.object.put", "nil artifact stream", false)
	}
	finalKey, err := objectKey(manifest.ArtifactId)
	if err != nil {
		return nil, err
	}
	stagingKey := stagingPrefix(manifest.ArtifactId) + "upload.tdba"
	upload, err := t.backend.CreateMultipartUpload(ctx, stagingKey)
	if err != nil {
		return nil, err
	}
	completed := false
	defer func() {
		if !completed {
			_ = t.backend.AbortMultipartUpload(context.Background(), stagingKey, upload.UploadId)
		}
	}()
	h := sha256.New()
	var total int64
	parts := make([]MultipartPart, 0)
	for partNumber := 1; ; partNumber++ {
		chunk, readErr := readBoundedPart(stream, t.partSize)
		if len(chunk) > 0 {
			_, _ = h.Write(chunk)
			total += int64(len(chunk))
			part, err := t.backend.UploadPart(ctx, stagingKey, upload.UploadId, partNumber, chunk)
			if err != nil {
				return nil, errors.Join(readErrIfNotEOF(readErr), err)
			}
			parts = append(parts, *part)
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
	}
	if len(parts) == 0 {
		part, err := t.backend.UploadPart(ctx, stagingKey, upload.UploadId, 1, nil)
		if err != nil {
			return nil, err
		}
		parts = append(parts, *part)
	}
	digest := hex.EncodeToString(h.Sum(nil))
	if manifest.StoredByteLength != 0 && total != manifest.StoredByteLength {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, "transfer.object.put", "artifact byte length does not match manifest", false)
	}
	if manifest.StoredSha256 != "" && digest != manifest.StoredSha256 {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, "transfer.object.put", "artifact digest does not match manifest", false)
	}
	staged, err := t.backend.CompleteMultipartUpload(ctx, stagingKey, upload.UploadId, parts)
	if err != nil {
		return nil, err
	}
	completed = true
	// Independent staging verification is a fresh read, not trust in upload metadata.
	sr, _, err := t.backend.GetObject(ctx, stagingKey, staged.VersionId)
	if err != nil {
		return nil, err
	}
	stagedDigest, stagedLen, readErr := hashReader(sr)
	closeErr := sr.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return nil, err
	}
	if stagedDigest != digest || stagedLen != total {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, "transfer.object.put", "staged artifact independent verification failed", false)
	}
	var published *ObjectVersion
	if existing, headErr := t.backend.HeadObject(ctx, finalKey, ""); headErr == nil {
		// Do not trust a retry merely because it names the same artifact. The new
		// stream was fully staged and measured above; existing bytes must be the
		// same independently measured bytes, otherwise the artifact identity is
		// occupied by divergent content.
		published = existing
	} else if errors.Is(headErr, core.ErrRecordNotFound) {
		published, err = t.backend.CopyObject(ctx, stagingKey, finalKey, true)
		if err != nil {
			return nil, err
		}
	} else {
		return nil, headErr
	}
	fr, _, err := t.backend.GetObject(ctx, finalKey, published.VersionId)
	if err != nil {
		return nil, err
	}
	finalDigest, finalLen, readErr := hashReader(fr)
	closeErr = fr.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return nil, err
	}
	if finalDigest != digest || finalLen != total {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, "transfer.object.put", "published artifact independent verification failed", false)
	}
	// Publish the canonical manifest sidecar beside the flat envelope object.
	// It is canonical JSON, measured from the round-tripped manifest supplied by
	// the envelope writer, and copied create-only through the same collision-safe
	// staging discipline as the artifact bytes.
	manifestBytes, err := core.MarshalCanonical(manifest)
	if err != nil {
		return nil, err
	}
	sidecarKey, err := manifestKey(manifest.ArtifactId)
	if err != nil {
		return nil, err
	}
	stagingManifestKey := stagingPrefix(manifest.ArtifactId) + "manifest.json"
	if _, err := t.backend.PutObject(ctx, stagingManifestKey, manifestBytes); err != nil {
		return nil, err
	}
	var publishedManifest *ObjectVersion
	if existing, headErr := t.backend.HeadObject(ctx, sidecarKey, ""); headErr == nil {
		publishedManifest = existing
	} else if errors.Is(headErr, core.ErrRecordNotFound) {
		publishedManifest, err = t.backend.CopyObject(ctx, stagingManifestKey, sidecarKey, true)
		if err != nil && !core.IsCode(err, core.ErrorCodeRegistryConflict) {
			return nil, err
		}
		if publishedManifest == nil {
			publishedManifest, err = t.backend.HeadObject(ctx, sidecarKey, "")
			if err != nil {
				return nil, err
			}
		}
	} else {
		return nil, headErr
	}
	mr, _, err := t.backend.GetObject(ctx, sidecarKey, publishedManifest.VersionId)
	if err != nil {
		return nil, err
	}
	publishedManifestBytes, readErr := io.ReadAll(mr)
	closeErr = mr.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return nil, err
	}
	if !bytes.Equal(publishedManifestBytes, manifestBytes) {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, "transfer.object.put", "published manifest sidecar does not match canonical manifest", false)
	}
	_ = t.deleteAllVersions(ctx, stagingPrefix(manifest.ArtifactId))
	return t.locator(manifest.ArtifactId, finalKey, published, publishedManifest), nil
}

func readErrIfNotEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func (t *ObjectTransport) GetArtifact(ctx context.Context, locator core.ArtifactLocator) (*core.TenantArtifactManifest, io.ReadCloser, error) {
	key, version, _, err := t.keyForLocator(locator)
	if err != nil {
		return nil, nil, err
	}
	probe, _, err := t.backend.GetObject(ctx, key, version)
	if err != nil {
		return nil, nil, core.WrapError(core.ErrorCodeArtifactNotFound, "transfer.object.get", "artifact object not found", false, err)
	}
	manifest, readErr := core.ReadEnvelopeHeader(probe)
	closeErr := probe.Close()
	if readErr != nil {
		return nil, nil, errors.Join(readErr, closeErr)
	}
	if sidecar := locatorString(locator, "manifestKey"); sidecar != "" {
		mr, _, sidecarErr := t.backend.GetObject(ctx, sidecar, locatorString(locator, "manifestVersionId"))
		if sidecarErr == nil {
			data, readErr := io.ReadAll(mr)
			closeErr := mr.Close()
			if err := errors.Join(readErr, closeErr); err != nil {
				return nil, nil, err
			}
			var sidecarManifest core.TenantArtifactManifest
			if err := core.UnmarshalCanonical(data, &sidecarManifest); err != nil {
				return nil, nil, core.NewError(core.ErrorCodeArtifactCorrupt, "transfer.object.get", "manifest sidecar is not canonical artifact manifest JSON", false).WithCause(err)
			}
			if sidecarManifest.ArtifactId != manifest.ArtifactId || sidecarManifest.FormatVersion != manifest.FormatVersion || sidecarManifest.Envelope != manifest.Envelope || sidecarManifest.Purpose != manifest.Purpose || sidecarManifest.Coverage != manifest.Coverage {
				return nil, nil, core.NewError(core.ErrorCodeArtifactCorrupt, "transfer.object.get", "manifest sidecar identity does not match immutable envelope header", false)
			}
		} else if !errors.Is(sidecarErr, core.ErrRecordNotFound) {
			return nil, nil, sidecarErr
		}
	}
	stream, _, err := t.backend.GetObject(ctx, key, version)
	if err != nil {
		return nil, nil, err
	}
	return manifest, stream, nil
}

func (t *ObjectTransport) VerifyArtifact(ctx context.Context, locator core.ArtifactLocator, expected core.TenantArtifactManifest) (*core.ArtifactVerificationResult, error) {
	key, version, _, err := t.keyForLocator(locator)
	if err != nil {
		return nil, err
	}
	r, _, err := t.backend.GetObject(ctx, key, version)
	if err != nil {
		return nil, core.WrapError(core.ErrorCodeArtifactNotFound, "transfer.object.verify", "artifact object not found", false, err)
	}
	digest, length, readErr := hashReader(r)
	closeErr := r.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return nil, err
	}
	headerStream, _, err := t.backend.GetObject(ctx, key, version)
	if err != nil {
		return nil, err
	}
	manifest, err := core.ReadEnvelopeHeader(headerStream)
	closeErr = headerStream.Close()
	if err = errors.Join(err, closeErr); err != nil {
		return nil, err
	}
	manifestDigest, err := core.ManifestHeaderSha256(*manifest)
	if err != nil {
		return nil, err
	}
	verified := manifest.ArtifactId == expected.ArtifactId && digest == expected.StoredSha256 && length == expected.StoredByteLength
	result := &core.ArtifactVerificationResult{Verified: verified, StoredByteLength: length, StoredSha256: digest, ManifestSha256: manifestDigest, PayloadByteLength: &manifest.PayloadByteLength, VerificationEvidence: core.JSONObject{"backend": t.backend.Name(), "key": key}}
	if manifest.PayloadSha256 != nil {
		v := *manifest.PayloadSha256
		result.PayloadSha256 = &v
	}
	if !verified {
		return result, core.NewError(core.ErrorCodeArtifactCorrupt, "transfer.object.verify", "artifact bytes do not match catalog evidence", false)
	}
	return result, nil
}

func (t *ObjectTransport) deleteAllVersions(ctx context.Context, prefix string) error {
	versions, err := t.backend.ListObjectVersions(ctx, prefix)
	if err != nil {
		return err
	}
	var out error
	for _, version := range versions {
		out = errors.Join(out, t.backend.DeleteObjectVersion(ctx, version.Key, version.VersionId))
	}
	return out
}

// DeleteArtifact is retention/legal-hold aware. Erasure and purge requests must
// include object versions and delete markers explicitly; otherwise the receipt
// is blocked rather than falsely reporting physical erasure. Incomplete
// multipart/staging state is always in scope for the artifact identity.
func (t *ObjectTransport) DeleteArtifact(ctx context.Context, locator core.ArtifactLocator, request core.ArtifactDeletionRequest) (*core.ArtifactDeletionReceipt, error) {
	key, _, id, err := t.keyForLocator(locator)
	if err != nil {
		return nil, err
	}
	if request.LegalHoldId != nil && *request.LegalHoldId != "" {
		return &core.ArtifactDeletionReceipt{Deleted: false, Blocked: true, BlockReason: "legal-hold-active", Evidence: request.Evidence}, core.NewError(core.ErrorCodeLegalHoldActive, "transfer.object.delete", "artifact deletion is blocked by legal hold", false)
	}
	versions, err := t.backend.ListObjectVersions(ctx, key)
	if err != nil {
		return nil, err
	}
	if sidecar := locatorString(locator, "manifestKey"); sidecar != "" {
		manifestVersions, err := t.backend.ListObjectVersions(ctx, sidecar)
		if err != nil {
			return nil, err
		}
		versions = append(versions, manifestVersions...)
	}
	staging, err := t.backend.ListObjectVersions(ctx, stagingPrefix(id))
	if err != nil {
		return nil, err
	}
	allVersions := append(append([]ObjectVersion(nil), versions...), staging...)
	if len(versions) > 1 && !request.IncludeVersions {
		return &core.ArtifactDeletionReceipt{Deleted: false, Blocked: true, BlockReason: "object-versions-not-in-scope", Evidence: core.JSONObject{"versions": len(versions)}}, nil
	}
	var deletedBytes int64
	for _, version := range allVersions {
		deletedBytes += version.ByteLength
		if err := t.backend.DeleteObjectVersion(ctx, version.Key, version.VersionId); err != nil {
			return nil, err
		}
	}
	// Aborting orphaned multipart state is part of the artifact-erasure boundary.
	uploads, err := t.backend.ListMultipartUploads(ctx, stagingPrefix(id))
	if err != nil {
		return nil, err
	}
	for _, upload := range uploads {
		if err := t.backend.AbortMultipartUpload(ctx, upload.Key, upload.UploadId); err != nil {
			return nil, err
		}
	}
	return &core.ArtifactDeletionReceipt{Deleted: len(allVersions) != 0, DeletedBytes: deletedBytes, Evidence: core.JSONObject{"backend": t.backend.Name(), "versionsDeleted": len(allVersions), "multipartAborted": len(uploads), "includeVersions": request.IncludeVersions}}, nil
}

// PurgeIncompleteMultipart aborts orphaned multipart state and old staging
// object versions at or before the age cutoff. Final immutable artifacts are
// never touched by this lifecycle operation.
func (t *ObjectTransport) PurgeIncompleteMultipart(ctx context.Context, olderThan time.Time) (int, error) {
	uploads, err := t.backend.ListMultipartUploads(ctx, "staging/")
	if err != nil {
		return 0, err
	}
	count := 0
	for _, upload := range uploads {
		if upload.InitiatedAt.After(olderThan) {
			continue
		}
		if err := t.backend.AbortMultipartUpload(ctx, upload.Key, upload.UploadId); err != nil {
			return count, err
		}
		count++
	}
	versions, err := t.backend.ListObjectVersions(ctx, "staging/")
	if err != nil {
		return count, err
	}
	for _, version := range versions {
		if version.LastModified.After(olderThan) {
			continue
		}
		if err := t.backend.DeleteObjectVersion(ctx, version.Key, version.VersionId); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

// MemoryObjectStore is a deterministic object-store-semantics backend used by
// conformance tests and as the reference implementation of the backend contract.
// It implements versioning, delete markers as explicit tombstone versions, and
// multipart lifecycle without cloud/sdk dependencies.
type MemoryObjectStore struct {
	mu       sync.Mutex
	name     string
	objects  map[string][]ObjectVersion
	data     map[string][]byte
	uploads  map[string]*memoryUpload
	sequence int64
}

type memoryUpload struct {
	meta    MultipartUpload
	parts   map[int][]byte
	aborted bool
}

func NewMemoryObjectStore(name string) *MemoryObjectStore {
	if name == "" {
		name = "memory-object-store"
	}
	return &MemoryObjectStore{name: name, objects: map[string][]ObjectVersion{}, data: map[string][]byte{}, uploads: map[string]*memoryUpload{}}
}
func (m *MemoryObjectStore) Name() string { return m.name }
func (m *MemoryObjectStore) nextVersion() string {
	m.sequence++
	return fmt.Sprintf("v%016x", m.sequence)
}
func (m *MemoryObjectStore) dataKey(key, version string) string { return key + "\x00" + version }

func (m *MemoryObjectStore) putLocked(key string, body []byte) *ObjectVersion {
	version := m.nextVersion()
	copyBody := append([]byte(nil), body...)
	v := ObjectVersion{Key: key, VersionId: version, ByteLength: int64(len(body)), Sha256: hashBytes(body), LastModified: time.Now().UTC()}
	m.objects[key] = append(m.objects[key], v)
	m.data[m.dataKey(key, version)] = copyBody
	return &v
}
func (m *MemoryObjectStore) PutObject(ctx context.Context, key string, body []byte) (*ObjectVersion, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.putLocked(key, body), nil
}
func (m *MemoryObjectStore) CopyObject(ctx context.Context, sourceKey, targetKey string, requireAbsent bool) (*ObjectVersion, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if requireAbsent && len(m.liveVersionsLocked(targetKey)) != 0 {
		return nil, core.NewError(core.ErrorCodeRegistryConflict, "transfer.memory.copy", "target object already exists", true)
	}
	versions := m.liveVersionsLocked(sourceKey)
	if len(versions) == 0 {
		return nil, core.ErrRecordNotFound
	}
	current := versions[len(versions)-1]
	body := append([]byte(nil), m.data[m.dataKey(sourceKey, current.VersionId)]...)
	return m.putLocked(targetKey, body), nil
}
func (m *MemoryObjectStore) liveVersionsLocked(key string) []ObjectVersion {
	out := make([]ObjectVersion, 0)
	for _, v := range m.objects[key] {
		if !v.DeleteMarker {
			out = append(out, v)
		}
	}
	return out
}
func (m *MemoryObjectStore) GetObject(ctx context.Context, key, versionId string) (io.ReadCloser, *ObjectVersion, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	versions := m.objects[key]
	if versionId == "" {
		live := m.liveVersionsLocked(key)
		if len(live) == 0 {
			return nil, nil, core.ErrRecordNotFound
		}
		versionId = live[len(live)-1].VersionId
	}
	for i := len(versions) - 1; i >= 0; i-- {
		v := versions[i]
		if v.VersionId == versionId && !v.DeleteMarker {
			body := append([]byte(nil), m.data[m.dataKey(key, versionId)]...)
			copyVersion := v
			return io.NopCloser(bytes.NewReader(body)), &copyVersion, nil
		}
	}
	return nil, nil, core.ErrRecordNotFound
}
func (m *MemoryObjectStore) HeadObject(ctx context.Context, key, versionId string) (*ObjectVersion, error) {
	r, v, err := m.GetObject(ctx, key, versionId)
	if r != nil {
		_ = r.Close()
	}
	return v, err
}
func (m *MemoryObjectStore) ListObjectVersions(ctx context.Context, prefix string) ([]ObjectVersion, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]ObjectVersion, 0)
	for key, versions := range m.objects {
		if strings.HasPrefix(key, prefix) {
			out = append(out, versions...)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Key == out[j].Key {
			return out[i].VersionId < out[j].VersionId
		}
		return out[i].Key < out[j].Key
	})
	return out, nil
}
func (m *MemoryObjectStore) DeleteObjectVersion(ctx context.Context, key, versionId string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	versions := m.objects[key]
	for i, v := range versions {
		if v.VersionId == versionId || (versionId == "" && i == len(versions)-1) {
			delete(m.data, m.dataKey(key, v.VersionId))
			m.objects[key] = append(versions[:i], versions[i+1:]...)
			if len(m.objects[key]) == 0 {
				delete(m.objects, key)
			}
			return nil
		}
	}
	return core.ErrRecordNotFound
}
func (m *MemoryObjectStore) CreateMultipartUpload(ctx context.Context, key string) (*MultipartUpload, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := "upload-" + m.nextVersion()
	meta := MultipartUpload{Key: key, UploadId: id, InitiatedAt: time.Now().UTC()}
	m.uploads[key+"\x00"+id] = &memoryUpload{meta: meta, parts: map[int][]byte{}}
	copy := meta
	return &copy, nil
}
func (m *MemoryObjectStore) UploadPart(ctx context.Context, key, uploadId string, partNumber int, body []byte) (*MultipartPart, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u := m.uploads[key+"\x00"+uploadId]
	if u == nil || u.aborted || partNumber < 1 {
		return nil, fmt.Errorf("multipart upload/part invalid")
	}
	u.parts[partNumber] = append([]byte(nil), body...)
	return &MultipartPart{PartNumber: partNumber, ETag: hashBytes(body), ByteLength: int64(len(body))}, nil
}
func (m *MemoryObjectStore) CompleteMultipartUpload(ctx context.Context, key, uploadId string, parts []MultipartPart) (*ObjectVersion, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	handle := key + "\x00" + uploadId
	u := m.uploads[handle]
	if u == nil || u.aborted {
		return nil, fmt.Errorf("multipart upload is not open")
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i].PartNumber < parts[j].PartNumber })
	var body []byte
	last := 0
	for _, part := range parts {
		if part.PartNumber <= last {
			return nil, fmt.Errorf("multipart parts are not strictly increasing")
		}
		last = part.PartNumber
		chunk, ok := u.parts[part.PartNumber]
		if !ok || hashBytes(chunk) != part.ETag {
			return nil, fmt.Errorf("multipart part evidence mismatch")
		}
		body = append(body, chunk...)
	}
	delete(m.uploads, handle)
	return m.putLocked(key, body), nil
}
func (m *MemoryObjectStore) AbortMultipartUpload(ctx context.Context, key, uploadId string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if u := m.uploads[key+"\x00"+uploadId]; u != nil {
		u.aborted = true
		delete(m.uploads, key+"\x00"+uploadId)
	}
	return nil
}
func (m *MemoryObjectStore) ListMultipartUploads(ctx context.Context, prefix string) ([]MultipartUpload, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]MultipartUpload, 0)
	for _, u := range m.uploads {
		if strings.HasPrefix(u.meta.Key, prefix) {
			out = append(out, u.meta)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UploadId < out[j].UploadId })
	return out, nil
}

var _ ObjectStoreBackend = (*MemoryObjectStore)(nil)
var _ core.TransferTransport = (*ObjectTransport)(nil)
