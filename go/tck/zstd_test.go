package tck

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// typescriptGeneratedCompressedEnvelopeHex is a tdba1 envelope emitted by the
// TypeScript core binding using node:zlib zstd compression. Its 15,872-byte
// repetitive plaintext compresses to 82 bytes and therefore exercises real
// entropy-coded zstd blocks rather than the raw-block subset.
const typescriptGeneratedCompressedEnvelopeHex = "54444241310a000001be7b2261727469666163744964223a2230313962386633612d303066312d373030302d383030302d303030303030303030306631222c2261727469666163744b696e64223a2273716c6974652d64617461626173652d696d616765222c22636f6d7072657373696f6e223a227a737464222c22636f766572616765223a22636f6d706c6574652d706f73742d667265657a65222c22637265617465644174223a22323032362d30312d30325430333a30343a30352e3030365a222c22656e67696e65223a2273716c697465222c22656e76656c6f7065223a227464626131222c22666f726d617456657273696f6e223a312c2269736f6c6174696f6e223a2273716c6974652d6461746162617365222c227061796c6f6164427974654c656e677468223a223135383732222c227061796c6f61644d6564696154797065223a226170706c69636174696f6e2f766e642e73716c69746533222c227061796c6f6164536861323536223a2231636232653362633530633966633933396337366165613837313631613638623334623563393064313135323438643834613735303635306161616231643865222c22707572706f7365223a226261636b7570227d28b52ffd60003d450200e40374656e616e742d64622074797065736372697074207a73746420636f6d7072657373656420626c6f636b20726f756e642d7472697020666978747572650a0100fedb033e4001"

func TestTypeScriptCompressedZstdEnvelopeRoundTrip(t *testing.T) {
	if err := ensureConformanceZstdCodec(); err != nil {
		t.Fatal(err)
	}
	envelope, err := hex.DecodeString(typescriptGeneratedCompressedEnvelopeHex)
	if err != nil {
		t.Fatal(err)
	}
	wantPayload := bytes.Repeat([]byte("tenant-db typescript zstd compressed block round-trip fixture\n"), 256)
	if len(envelope) >= len(wantPayload) {
		t.Fatalf("fixture is not compressed: envelope=%d payload=%d", len(envelope), len(wantPayload))
	}
	var plaintext bytes.Buffer
	result, err := core.ReadEnvelope(context.Background(), bytes.NewReader(envelope), &plaintext, core.EnvelopeReadOptions{})
	if err != nil {
		t.Fatalf("Go failed to decode TypeScript compressed zstd envelope: %v", err)
	}
	if !bytes.Equal(plaintext.Bytes(), wantPayload) {
		t.Fatalf("payload mismatch: got %d bytes want %d", plaintext.Len(), len(wantPayload))
	}
	if result.PayloadByteLength != int64(len(wantPayload)) {
		t.Fatalf("manifest plaintext length mismatch: %d", result.PayloadByteLength)
	}
}

func TestConformanceZstdCodecStreamsCompressedBlocks(t *testing.T) {
	codec := conformanceZstdCodec{}
	payload := bytes.Repeat([]byte("0123456789abcdef tenant-db streaming zstd\n"), 4096)
	var compressed bytes.Buffer
	writer, err := codec.NewWriter(&compressed)
	if err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{1, 7, 4096, 31, 8192, 1000} {
		if len(payload) == 0 {
			break
		}
		if size > len(payload) {
			size = len(payload)
		}
		if _, err := writer.Write(payload[:size]); err != nil {
			t.Fatalf("write chunk: %v", err)
		}
		copy(payload, payload[size:])
		payload = payload[:len(payload)-size]
	}
	for len(payload) != 0 {
		n := len(payload)
		if n > 2048 {
			n = 2048
		}
		if _, err := writer.Write(payload[:n]); err != nil {
			t.Fatalf("write remainder: %v", err)
		}
		payload = payload[n:]
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if compressed.Len() >= 4096 {
		t.Fatalf("zstd output is not materially compressed: %d bytes", compressed.Len())
	}

	reader, err := codec.NewReader(bytes.NewReader(compressed.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	var roundTrip bytes.Buffer
	if _, err := io.CopyBuffer(&roundTrip, reader, make([]byte, 997)); err != nil {
		t.Fatalf("streaming decode: %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("0123456789abcdef tenant-db streaming zstd\n"), 4096)
	if !bytes.Equal(roundTrip.Bytes(), want) {
		t.Fatal("streaming zstd round-trip mismatch")
	}
}
