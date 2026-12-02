// Package benchmarks contains deterministic Phase 0 benchmark scaffolding.
// These benchmarks intentionally skip before measuring: Phase 0 makes no
// performance claim. They exist so CI has a stable command and later phases can
// fill in comparable workloads without changing package layout or names.
package benchmarks

import "testing"

const unmeasured = "unmeasured target / no performance claim yet"

func skipUnmeasured(b *testing.B, target string) {
	b.Helper()
	b.Skipf("%s: %s", target, unmeasured)
}

func BenchmarkCanonicalJSONEncode1MiBScaffold(b *testing.B) {
	skipUnmeasured(b, "canonical JSON encode 1 MiB deterministic object")
}

func BenchmarkCanonicalJSONDecode1MiBScaffold(b *testing.B) {
	skipUnmeasured(b, "canonical JSON decode 1 MiB deterministic object")
}

func BenchmarkTDBA1Write1GiBScaffold(b *testing.B) {
	skipUnmeasured(b, "tdba1 streaming write 1 GiB deterministic payload")
}

func BenchmarkTDBA1Read1GiBScaffold(b *testing.B) {
	skipUnmeasured(b, "tdba1 streaming read/verify 1 GiB deterministic payload")
}

func BenchmarkTDBA1GCMEncrypt1GiBScaffold(b *testing.B) {
	skipUnmeasured(b, "tdba1 AES-256-GCM streaming encrypt 1 GiB")
}

func BenchmarkTDBA1GCMDecrypt1GiBScaffold(b *testing.B) {
	skipUnmeasured(b, "tdba1 AES-256-GCM streaming decrypt/authenticate 1 GiB")
}

func BenchmarkZstdCompress1GiBScaffold(b *testing.B) {
	skipUnmeasured(b, "zstd streaming compress 1 GiB deterministic payload")
}

func BenchmarkZstdDecompress1GiBScaffold(b *testing.B) {
	skipUnmeasured(b, "zstd streaming decompress 1 GiB deterministic payload")
}

func BenchmarkSHA256Stream1GiBScaffold(b *testing.B) {
	skipUnmeasured(b, "SHA-256 streaming digest 1 GiB deterministic payload")
}
