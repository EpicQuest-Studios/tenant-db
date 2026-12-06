package transfer

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// S3Config configures a minimal SigV4 S3-compatible object backend. It uses
// only the standard library, keeping portable transfer free of cloud SDKs.
// Credentials must be supplied by deployment secret injection; they are never
// logged or placed in artifact locators.
type S3Config struct {
	Endpoint        string
	Region          string
	Bucket          string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	PathStyle       bool
	HTTPClient      *http.Client
}

type S3Backend struct {
	cfg      S3Config
	client   *http.Client
	endpoint *url.URL
}

func NewS3Backend(cfg S3Config) (*S3Backend, error) {
	if cfg.Endpoint == "" || cfg.Region == "" || cfg.Bucket == "" || cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return nil, fmt.Errorf("s3 endpoint, region, bucket, and credentials are required")
	}
	endpoint, err := url.Parse(cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	if endpoint.Scheme != "https" && endpoint.Scheme != "http" {
		return nil, fmt.Errorf("s3 endpoint must use http(s)")
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 60 * time.Second}
	}
	return &S3Backend{cfg: cfg, client: cfg.HTTPClient, endpoint: endpoint}, nil
}
func (s *S3Backend) Name() string { return "s3:" + s.cfg.Bucket }

func escapeKey(key string) string {
	parts := strings.Split(key, "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return strings.Join(parts, "/")
}
func (s *S3Backend) objectURL(key string, query url.Values) *url.URL {
	u := *s.endpoint
	escaped := escapeKey(key)
	if s.cfg.PathStyle {
		u.Path = path.Join(u.Path, s.cfg.Bucket, key)
		u.RawPath = path.Join(u.EscapedPath(), url.PathEscape(s.cfg.Bucket), escaped)
	} else {
		u.Host = s.cfg.Bucket + "." + u.Host
		u.Path = path.Join(u.Path, key)
		u.RawPath = path.Join(u.EscapedPath(), escaped)
	}
	u.RawQuery = query.Encode()
	return &u
}
func sha256Hex(data []byte) string { sum := sha256.Sum256(data); return hex.EncodeToString(sum[:]) }
func hmacSHA256(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	_, _ = h.Write([]byte(data))
	return h.Sum(nil)
}

func canonicalQuery(query url.Values) string {
	keys := make([]string, 0, len(query))
	for k := range query {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0)
	for _, k := range keys {
		values := append([]string(nil), query[k]...)
		sort.Strings(values)
		for _, v := range values {
			parts = append(parts, url.QueryEscape(k)+"="+url.QueryEscape(v))
		}
	}
	return strings.Join(parts, "&")
}

func (s *S3Backend) sign(req *http.Request, payloadHash string, now time.Time) {
	amz := now.UTC().Format("20060102T150405Z")
	date := now.UTC().Format("20060102")
	req.Header.Set("x-amz-date", amz)
	req.Header.Set("x-amz-content-sha256", payloadHash)
	if s.cfg.SessionToken != "" {
		req.Header.Set("x-amz-security-token", s.cfg.SessionToken)
	}
	host := req.URL.Host
	headerLines := "host:" + host + "\n" + "x-amz-content-sha256:" + payloadHash + "\n" + "x-amz-date:" + amz + "\n"
	signed := "host;x-amz-content-sha256;x-amz-date"
	if s.cfg.SessionToken != "" {
		headerLines += "x-amz-security-token:" + s.cfg.SessionToken + "\n"
		signed = "host;x-amz-content-sha256;x-amz-date;x-amz-security-token"
	}
	uri := req.URL.EscapedPath()
	if uri == "" {
		uri = "/"
	}
	canonical := strings.Join([]string{req.Method, uri, canonicalQuery(req.URL.Query()), headerLines, signed, payloadHash}, "\n")
	scope := date + "/" + s.cfg.Region + "/s3/aws4_request"
	stringToSign := "AWS4-HMAC-SHA256\n" + amz + "\n" + scope + "\n" + sha256Hex([]byte(canonical))
	kDate := hmacSHA256([]byte("AWS4"+s.cfg.SecretAccessKey), date)
	kRegion := hmacSHA256(kDate, s.cfg.Region)
	kService := hmacSHA256(kRegion, "s3")
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+s.cfg.AccessKeyID+"/"+scope+", SignedHeaders="+signed+", Signature="+signature)
}

func (s *S3Backend) do(ctx context.Context, method, key string, query url.Values, body []byte, headers map[string]string) ([]byte, http.Header, error) {
	if query == nil {
		query = url.Values{}
	}
	u := s.objectURL(key, query)
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	s.sign(req, sha256Hex(body), time.Now().UTC())
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err := joinErr(readErr, nil); err != nil {
		return nil, nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		if resp.StatusCode == http.StatusNotFound {
			return nil, resp.Header, fmt.Errorf("s3 %s %s not found: %w", method, key, core.ErrRecordNotFound)
		}
		return nil, resp.Header, fmt.Errorf("s3 %s %s failed status=%d body=%s", method, key, resp.StatusCode, string(data))
	}
	return data, resp.Header, nil
}

func (s *S3Backend) doStream(ctx context.Context, key string, query url.Values) (io.ReadCloser, http.Header, error) {
	if query == nil {
		query = url.Values{}
	}
	u := s.objectURL(key, query)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, nil, err
	}
	s.sign(req, sha256Hex(nil), time.Now().UTC())
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		defer resp.Body.Close()
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if resp.StatusCode == http.StatusNotFound {
			return nil, resp.Header, fmt.Errorf("s3 GET %s not found: %w", key, core.ErrRecordNotFound)
		}
		return nil, resp.Header, fmt.Errorf("s3 GET %s failed status=%d body=%s", key, resp.StatusCode, string(data))
	}
	return resp.Body, resp.Header, nil
}

func joinErr(a, b error) error {
	if a != nil {
		return a
	}
	return b
}

func (s *S3Backend) PutObject(ctx context.Context, key string, body []byte) (*ObjectVersion, error) {
	_, header, err := s.do(ctx, http.MethodPut, key, nil, body, nil)
	if err != nil {
		return nil, err
	}
	return &ObjectVersion{Key: key, VersionId: header.Get("x-amz-version-id"), ByteLength: int64(len(body)), Sha256: sha256Hex(body), LastModified: time.Now().UTC()}, nil
}

// CopyObject uses a create-only target when the backend exposes atomic target
// conditional-copy support. The portable S3 CopyObject API has no standard
// If-None-Match precondition for the destination, so on plain S3 requireAbsent
// is necessarily a checked-before-copy collision guard rather than a single
// atomic compare-and-create operation. Collision resistance therefore comes
// from immutable UUID artifact identities plus staging, digest verification,
// and create-only-capable backends (the in-memory backend is atomic). Operators
// requiring a stronger backend-specific primitive may wrap ObjectStoreBackend;
// the transport still treats an existing divergent artifact as corruption and
// never blindly overwrites it.
func (s *S3Backend) CopyObject(ctx context.Context, sourceKey, targetKey string, requireAbsent bool) (*ObjectVersion, error) {
	if requireAbsent {
		if _, err := s.HeadObject(ctx, targetKey, ""); err == nil {
			return nil, fmt.Errorf("target object already exists")
		} else if !errors.Is(err, core.ErrRecordNotFound) {
			return nil, err
		}
	}
	source := "/" + s.cfg.Bucket + "/" + escapeKey(sourceKey)
	_, header, err := s.do(ctx, http.MethodPut, targetKey, nil, nil, map[string]string{"x-amz-copy-source": source})
	if err != nil {
		return nil, err
	}
	// Re-read metadata because CopyObject response does not consistently expose
	// version identifiers across S3-compatible implementations.
	stat, statErr := s.HeadObject(ctx, targetKey, "")
	if statErr == nil {
		return stat, nil
	}
	return &ObjectVersion{Key: targetKey, VersionId: header.Get("x-amz-version-id"), LastModified: time.Now().UTC()}, nil
}
func (s *S3Backend) GetObject(ctx context.Context, key, versionId string) (io.ReadCloser, *ObjectVersion, error) {
	q := url.Values{}
	if versionId != "" {
		q.Set("versionId", versionId)
	}
	stream, header, err := s.doStream(ctx, key, q)
	if err != nil {
		return nil, nil, err
	}
	v := &ObjectVersion{Key: key, VersionId: header.Get("x-amz-version-id"), LastModified: time.Now().UTC()}
	if length, parseErr := parseInt64(header.Get("Content-Length")); parseErr == nil {
		v.ByteLength = length
	}
	return stream, v, nil
}
func (s *S3Backend) HeadObject(ctx context.Context, key, versionId string) (*ObjectVersion, error) {
	q := url.Values{}
	if versionId != "" {
		q.Set("versionId", versionId)
	}
	_, header, err := s.do(ctx, http.MethodHead, key, q, nil, nil)
	if err != nil {
		return nil, err
	}
	length, _ := parseInt64(header.Get("Content-Length"))
	return &ObjectVersion{Key: key, VersionId: header.Get("x-amz-version-id"), ByteLength: length, LastModified: time.Now().UTC()}, nil
}
func parseInt64(v string) (int64, error) { var n int64; _, err := fmt.Sscan(v, &n); return n, err }

type s3VersionsXML struct {
	IsTruncated         bool   `xml:"IsTruncated"`
	NextKeyMarker       string `xml:"NextKeyMarker"`
	NextVersionIdMarker string `xml:"NextVersionIdMarker"`
	Versions            []struct {
		Key          string `xml:"Key"`
		VersionId    string `xml:"VersionId"`
		Size         int64  `xml:"Size"`
		LastModified string `xml:"LastModified"`
	} `xml:"Version"`
	DeleteMarkers []struct {
		Key          string `xml:"Key"`
		VersionId    string `xml:"VersionId"`
		LastModified string `xml:"LastModified"`
	} `xml:"DeleteMarker"`
}

func parseS3Time(v string) time.Time { t, _ := time.Parse(time.RFC3339Nano, v); return t }
func (s *S3Backend) ListObjectVersions(ctx context.Context, prefix string) ([]ObjectVersion, error) {
	out := make([]ObjectVersion, 0)
	keyMarker, versionMarker := "", ""
	for {
		q := url.Values{"versions": {""}, "prefix": {prefix}}
		if keyMarker != "" {
			q.Set("key-marker", keyMarker)
		}
		if versionMarker != "" {
			q.Set("version-id-marker", versionMarker)
		}
		data, _, err := s.do(ctx, http.MethodGet, "", q, nil, nil)
		if err != nil {
			return nil, err
		}
		var parsed s3VersionsXML
		if err := xml.Unmarshal(data, &parsed); err != nil {
			return nil, err
		}
		for _, v := range parsed.Versions {
			out = append(out, ObjectVersion{Key: v.Key, VersionId: v.VersionId, ByteLength: v.Size, LastModified: parseS3Time(v.LastModified)})
		}
		for _, v := range parsed.DeleteMarkers {
			out = append(out, ObjectVersion{Key: v.Key, VersionId: v.VersionId, LastModified: parseS3Time(v.LastModified), DeleteMarker: true})
		}
		if !parsed.IsTruncated {
			return out, nil
		}
		if parsed.NextKeyMarker == "" {
			return nil, fmt.Errorf("s3 version listing truncated without next key marker")
		}
		keyMarker, versionMarker = parsed.NextKeyMarker, parsed.NextVersionIdMarker
	}
}
func (s *S3Backend) DeleteObjectVersion(ctx context.Context, key, versionId string) error {
	q := url.Values{}
	if versionId != "" {
		q.Set("versionId", versionId)
	}
	_, _, err := s.do(ctx, http.MethodDelete, key, q, nil, nil)
	return err
}
func (s *S3Backend) CreateMultipartUpload(ctx context.Context, key string) (*MultipartUpload, error) {
	data, _, err := s.do(ctx, http.MethodPost, key, url.Values{"uploads": {""}}, nil, nil)
	if err != nil {
		return nil, err
	}
	var parsed struct {
		UploadId string `xml:"UploadId"`
	}
	if err := xml.Unmarshal(data, &parsed); err != nil {
		return nil, err
	}
	return &MultipartUpload{Key: key, UploadId: parsed.UploadId, InitiatedAt: time.Now().UTC()}, nil
}
func (s *S3Backend) UploadPart(ctx context.Context, key, uploadId string, partNumber int, body []byte) (*MultipartPart, error) {
	q := url.Values{"partNumber": {fmt.Sprint(partNumber)}, "uploadId": {uploadId}}
	_, header, err := s.do(ctx, http.MethodPut, key, q, body, nil)
	if err != nil {
		return nil, err
	}
	return &MultipartPart{PartNumber: partNumber, ETag: strings.Trim(header.Get("ETag"), "\""), ByteLength: int64(len(body))}, nil
}
func (s *S3Backend) CompleteMultipartUpload(ctx context.Context, key, uploadId string, parts []MultipartPart) (*ObjectVersion, error) {
	var body strings.Builder
	body.WriteString(`<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	for _, part := range parts {
		etag := part.ETag
		if !strings.HasPrefix(etag, "\"") {
			etag = "\"" + etag + "\""
		}
		body.WriteString(fmt.Sprintf(`<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>`, part.PartNumber, etag))
	}
	body.WriteString(`</CompleteMultipartUpload>`)
	_, header, err := s.do(ctx, http.MethodPost, key, url.Values{"uploadId": {uploadId}}, []byte(body.String()), map[string]string{"Content-Type": "application/xml"})
	if err != nil {
		return nil, err
	}
	stat, statErr := s.HeadObject(ctx, key, "")
	if statErr == nil {
		return stat, nil
	}
	return &ObjectVersion{Key: key, VersionId: header.Get("x-amz-version-id"), LastModified: time.Now().UTC()}, nil
}
func (s *S3Backend) AbortMultipartUpload(ctx context.Context, key, uploadId string) error {
	_, _, err := s.do(ctx, http.MethodDelete, key, url.Values{"uploadId": {uploadId}}, nil, nil)
	return err
}

type s3UploadsXML struct {
	IsTruncated        bool   `xml:"IsTruncated"`
	NextKeyMarker      string `xml:"NextKeyMarker"`
	NextUploadIdMarker string `xml:"NextUploadIdMarker"`
	Uploads            []struct {
		Key       string `xml:"Key"`
		UploadId  string `xml:"UploadId"`
		Initiated string `xml:"Initiated"`
	} `xml:"Upload"`
}

func (s *S3Backend) ListMultipartUploads(ctx context.Context, prefix string) ([]MultipartUpload, error) {
	out := make([]MultipartUpload, 0)
	keyMarker, uploadMarker := "", ""
	for {
		q := url.Values{"uploads": {""}, "prefix": {prefix}}
		if keyMarker != "" {
			q.Set("key-marker", keyMarker)
		}
		if uploadMarker != "" {
			q.Set("upload-id-marker", uploadMarker)
		}
		data, _, err := s.do(ctx, http.MethodGet, "", q, nil, nil)
		if err != nil {
			return nil, err
		}
		var parsed s3UploadsXML
		if err := xml.Unmarshal(data, &parsed); err != nil {
			return nil, err
		}
		for _, u := range parsed.Uploads {
			out = append(out, MultipartUpload{Key: u.Key, UploadId: u.UploadId, InitiatedAt: parseS3Time(u.Initiated)})
		}
		if !parsed.IsTruncated {
			return out, nil
		}
		if parsed.NextKeyMarker == "" {
			return nil, fmt.Errorf("s3 multipart listing truncated without next key marker")
		}
		keyMarker, uploadMarker = parsed.NextKeyMarker, parsed.NextUploadIdMarker
	}
}

var _ ObjectStoreBackend = (*S3Backend)(nil)
