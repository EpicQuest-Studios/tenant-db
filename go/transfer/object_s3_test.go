package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

type fakeS3 struct {
	mu      sync.Mutex
	objects map[string][]byte
	parts   map[string]map[int][]byte
	next    int
}

func newFakeS3() *fakeS3 {
	return &fakeS3{objects: map[string][]byte{}, parts: map[string]map[int][]byte{}}
}
func (f *fakeS3) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=test-access/") {
			http.Error(w, "missing sigv4", 403)
			return
		}
		key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/bucket"), "/")
		f.mu.Lock()
		defer f.mu.Unlock()
		if r.Method == http.MethodPost && r.URL.Query().Has("uploads") {
			f.next++
			id := "upload-" + strconv.Itoa(f.next)
			f.parts[key+"\x00"+id] = map[int][]byte{}
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<InitiateMultipartUploadResult><UploadId>` + id + `</UploadId></InitiateMultipartUploadResult>`))
			return
		}
		if r.Method == http.MethodPut && r.URL.Query().Has("partNumber") {
			body, _ := io.ReadAll(r.Body)
			n, _ := strconv.Atoi(r.URL.Query().Get("partNumber"))
			f.parts[key+"\x00"+r.URL.Query().Get("uploadId")][n] = body
			sum := sha256.Sum256(body)
			w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
			w.WriteHeader(200)
			return
		}
		if r.Method == http.MethodPost && r.URL.Query().Has("uploadId") {
			parts := f.parts[key+"\x00"+r.URL.Query().Get("uploadId")]
			var out []byte
			for i := 1; ; i++ {
				part, ok := parts[i]
				if !ok {
					break
				}
				out = append(out, part...)
			}
			f.objects[key] = out
			delete(f.parts, key+"\x00"+r.URL.Query().Get("uploadId"))
			w.WriteHeader(200)
			return
		}
		if r.Method == http.MethodPut && r.Header.Get("x-amz-copy-source") == "" && !r.URL.Query().Has("partNumber") && !r.URL.Query().Has("uploadId") {
			body, _ := io.ReadAll(r.Body)
			f.objects[key] = append([]byte(nil), body...)
			w.WriteHeader(200)
			return
		}
		if r.Method == http.MethodPut && r.Header.Get("x-amz-copy-source") != "" {
			source := strings.TrimPrefix(strings.TrimPrefix(r.Header.Get("x-amz-copy-source"), "/bucket"), "/")
			body, ok := f.objects[source]
			if !ok {
				http.Error(w, "missing source", 404)
				return
			}
			f.objects[key] = append([]byte(nil), body...)
			w.WriteHeader(200)
			return
		}
		if r.Method == http.MethodHead {
			body, ok := f.objects[key]
			if !ok {
				http.Error(w, "not found", 404)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(200)
			return
		}
		if r.Method == http.MethodGet {
			body, ok := f.objects[key]
			if !ok {
				http.Error(w, "not found", 404)
				return
			}
			_, _ = w.Write(body)
			return
		}
		http.Error(w, "unexpected "+r.Method+" "+r.URL.String(), 500)
	})
}

func TestS3BackendSigV4MultipartCopyAndStreaming(t *testing.T) {
	fake := newFakeS3()
	server := httptest.NewServer(fake.handler(t))
	defer server.Close()
	backend, err := NewS3Backend(S3Config{Endpoint: server.URL, Region: "us-east-1", Bucket: "bucket", AccessKeyID: "test-access", SecretAccessKey: "test-secret", PathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	transport, err := NewObjectTransport(ObjectTransportConfig{Backend: backend, PartSize: 1024 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("s3"), 600000)
	manifest, locator, _ := putObjectTestArtifact(t, context.Background(), transport, payload)
	if locator["key"] == "" {
		t.Fatal("locator missing key")
	}
	header, stream, err := transport.GetArtifact(context.Background(), locator)
	if err != nil {
		t.Fatal(err)
	}
	if header.ArtifactId != manifest.ArtifactId {
		t.Fatal("manifest mismatch")
	}
	var roundTrip bytes.Buffer
	if _, err := core.ReadEnvelope(context.Background(), stream, &roundTrip, core.EnvelopeReadOptions{}); err != nil {
		t.Fatal(err)
	}
	_ = stream.Close()
	if !bytes.Equal(roundTrip.Bytes(), payload) {
		t.Fatal("s3 streamed payload mismatch")
	}
}

func TestS3BackendListVersionAndMultipartPagination(t *testing.T) {
	var versionMarkers, uploadMarkers []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		w.Header().Set("Content-Type", "application/xml")
		if q.Has("versions") {
			versionMarkers = append(versionMarkers, q.Get("key-marker")+"/"+q.Get("version-id-marker"))
			switch q.Get("key-marker") {
			case "":
				_, _ = w.Write([]byte(`<ListVersionsResult><IsTruncated>true</IsTruncated><NextKeyMarker>k2</NextKeyMarker><NextVersionIdMarker>v2</NextVersionIdMarker><Version><Key>k1</Key><VersionId>v1</VersionId><Size>3</Size><LastModified>2025-01-01T00:00:00Z</LastModified></Version></ListVersionsResult>`))
			case "k2":
				if q.Get("version-id-marker") != "v2" {
					t.Fatalf("missing version continuation marker: %q", q.Get("version-id-marker"))
				}
				_, _ = w.Write([]byte(`<ListVersionsResult><IsTruncated>false</IsTruncated><DeleteMarker><Key>k2</Key><VersionId>v3</VersionId><LastModified>2025-01-01T00:00:00Z</LastModified></DeleteMarker></ListVersionsResult>`))
			}
			return
		}
		if q.Has("uploads") {
			uploadMarkers = append(uploadMarkers, q.Get("key-marker")+"/"+q.Get("upload-id-marker"))
			switch q.Get("key-marker") {
			case "":
				_, _ = w.Write([]byte(`<ListMultipartUploadsResult><IsTruncated>true</IsTruncated><NextKeyMarker>k2</NextKeyMarker><NextUploadIdMarker>u2</NextUploadIdMarker><Upload><Key>k1</Key><UploadId>u1</UploadId><Initiated>2025-01-01T00:00:00Z</Initiated></Upload></ListMultipartUploadsResult>`))
			case "k2":
				if q.Get("upload-id-marker") != "u2" {
					t.Fatalf("missing upload continuation marker: %q", q.Get("upload-id-marker"))
				}
				_, _ = w.Write([]byte(`<ListMultipartUploadsResult><IsTruncated>false</IsTruncated><Upload><Key>k2</Key><UploadId>u3</UploadId><Initiated>2025-01-01T00:00:00Z</Initiated></Upload></ListMultipartUploadsResult>`))
			}
			return
		}
		http.Error(w, "unexpected", 500)
	}))
	defer server.Close()
	backend, err := NewS3Backend(S3Config{Endpoint: server.URL, Region: "us-east-1", Bucket: "bucket", AccessKeyID: "a", SecretAccessKey: "b", PathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	versions, err := backend.ListObjectVersions(context.Background(), "tenant-artifacts/")
	if err != nil || len(versions) != 2 || !versions[1].DeleteMarker {
		t.Fatalf("versions=%+v err=%v", versions, err)
	}
	uploads, err := backend.ListMultipartUploads(context.Background(), "tenant-artifacts/")
	if err != nil || len(uploads) != 2 {
		t.Fatalf("uploads=%+v err=%v", uploads, err)
	}
	if len(versionMarkers) != 2 || len(uploadMarkers) != 2 {
		t.Fatalf("pagination incomplete: versions=%v uploads=%v", versionMarkers, uploadMarkers)
	}
}
