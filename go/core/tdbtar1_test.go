package core

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"
)

func tarNumeric(dst []byte, value int64, width int) {
	s := fmt.Sprintf("%0*o", width-1, value)
	copy(dst, s)
}

func makeTDBTARHeader(t *testing.T, name string, size int64) []byte {
	t.Helper()
	block := make([]byte, 512)
	copy(block[:100], name)
	tarNumeric(block[100:108], 0644, 8)
	tarNumeric(block[108:116], 0, 8)
	tarNumeric(block[116:124], 0, 8)
	tarNumeric(block[124:136], size, 12)
	tarNumeric(block[136:148], 0, 12)
	block[156] = '0'
	copy(block[257:263], []byte("ustar\x00"))
	copy(block[263:265], []byte("00"))
	tarNumeric(block[329:337], 0, 8)
	tarNumeric(block[337:345], 0, 8)
	fixTDBTARChecksum(block)
	return block
}

func fixTDBTARChecksum(block []byte) {
	for i := 148; i < 156; i++ {
		block[i] = ' '
	}
	var sum int64
	for _, b := range block {
		sum += int64(b)
	}
	copy(block[148:156], []byte(fmt.Sprintf("%06o\x00 ", sum)))
}

func makeTDBTAR(t *testing.T, members map[string][]byte, order []string) []byte {
	t.Helper()
	var out bytes.Buffer
	for _, name := range order {
		data := members[name]
		out.Write(makeTDBTARHeader(t, name, int64(len(data))))
		out.Write(data)
		padding := (512 - (len(data) % 512)) % 512
		out.Write(make([]byte, padding))
	}
	out.Write(make([]byte, 1024))
	return out.Bytes()
}

func TestValidateTDBTAR1ValidDeterministicArchive(t *testing.T) {
	members := map[string][]byte{
		"tables/000001.csv": []byte("a,b\n1,2\n"),
		"tables/000002.csv": {},
		"manifest.json":     []byte(`{"format":"tdbtar1"}`),
	}
	// Bytewise order puts manifest.json before tables/.
	order := []string{"manifest.json", "tables/000001.csv", "tables/000002.csv"}
	archive := makeTDBTAR(t, members, order)
	got, err := ValidateTDBTAR1(bytes.NewReader(archive))
	if err != nil {
		t.Fatalf("ValidateTDBTAR1: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d members", len(got))
	}
	for i, name := range order {
		if got[i].Name != name || got[i].Size != int64(len(members[name])) {
			t.Fatalf("member %d mismatch: %#v", i, got[i])
		}
		if len(got[i].Sha256) != 64 {
			t.Fatalf("member %d missing digest", i)
		}
	}
}

func TestValidateTDBTAR1RejectsNonconformingProfiles(t *testing.T) {
	validMembers := map[string][]byte{"tables/000001.csv": []byte("x")}
	validOrder := []string{"tables/000001.csv"}

	t.Run("unsorted", func(t *testing.T) {
		archive := makeTDBTAR(t, map[string][]byte{"b.csv": {}, "a.csv": {}}, []string{"b.csv", "a.csv"})
		if _, err := ValidateTDBTAR1(bytes.NewReader(archive)); !errors.Is(err, ErrArtifactFormatUnsupported) {
			t.Fatalf("expected unsorted rejection, got %v", err)
		}
	})

	mutations := []struct {
		name   string
		mutate func(header []byte)
	}{
		{"typeflag", func(h []byte) { h[156] = '5' }},
		{"mtime", func(h []byte) { tarNumeric(h[136:148], 1, 12) }},
		{"mode", func(h []byte) { tarNumeric(h[100:108], 0600, 8) }},
		{"uid", func(h []byte) { tarNumeric(h[108:116], 1, 8) }},
		{"devmajor", func(h []byte) { tarNumeric(h[329:337], 1, 8) }},
		{"version", func(h []byte) { copy(h[263:265], []byte("  ")) }},
		{"prefix", func(h []byte) { copy(h[345:350], []byte("pref/")) }},
	}
	for _, mutation := range mutations {
		t.Run(mutation.name, func(t *testing.T) {
			archive := makeTDBTAR(t, validMembers, validOrder)
			header := append([]byte(nil), archive[:512]...)
			mutation.mutate(header)
			fixTDBTARChecksum(header)
			copy(archive[:512], header)
			if _, err := ValidateTDBTAR1(bytes.NewReader(archive)); !errors.Is(err, ErrArtifactFormatUnsupported) {
				t.Fatalf("expected rejection, got %v", err)
			}
		})
	}

	t.Run("member size limit", func(t *testing.T) {
		header := makeTDBTARHeader(t, "tables/000001.csv", TDBTAR1MemberSizeLimit)
		archive := append(header, make([]byte, 1024)...)
		if _, err := ValidateTDBTAR1(bytes.NewReader(archive)); !errors.Is(err, ErrArtifactFormatUnsupported) {
			t.Fatalf("expected member size rejection, got %v", err)
		}
	})

	t.Run("trailing bytes", func(t *testing.T) {
		archive := append(makeTDBTAR(t, validMembers, validOrder), 0)
		if _, err := ValidateTDBTAR1(bytes.NewReader(archive)); !errors.Is(err, ErrArtifactFormatUnsupported) {
			t.Fatalf("expected trailing rejection, got %v", err)
		}
	})

	t.Run("truncated", func(t *testing.T) {
		archive := makeTDBTAR(t, validMembers, validOrder)
		if _, err := ValidateTDBTAR1(bytes.NewReader(archive[:len(archive)-1])); !errors.Is(err, ErrArtifactCorrupt) {
			t.Fatalf("expected corruption rejection, got %v", err)
		}
	})

	for _, badName := range []string{"/absolute.csv", ".hidden.csv", "a/../b.csv", "bad name.csv", "dir/"} {
		t.Run("bad name "+badName, func(t *testing.T) {
			archive := makeTDBTAR(t, map[string][]byte{badName: {}}, []string{badName})
			if _, err := ValidateTDBTAR1(bytes.NewReader(archive)); !errors.Is(err, ErrArtifactFormatUnsupported) {
				t.Fatalf("expected bad-name rejection, got %v", err)
			}
		})
	}
}

func TestValidateTDBTAR1EOFHandling(t *testing.T) {
	if _, err := ValidateTDBTAR1(bytes.NewReader(nil)); !errors.Is(err, ErrArtifactCorrupt) {
		t.Fatalf("empty input: expected corruption, got %v", err)
	}
	zero := make([]byte, 1024)
	members, err := ValidateTDBTAR1(bytes.NewReader(zero))
	if err != nil {
		t.Fatalf("empty archive should validate: %v", err)
	}
	if len(members) != 0 {
		t.Fatalf("empty archive returned members: %#v", members)
	}
	_ = io.Discard
}

func TestValidateTDBTAR1RejectsLenientOctalLexicalForms(t *testing.T) {
	validMembers := map[string][]byte{"tables/000001.csv": []byte("x")}
	validOrder := []string{"tables/000001.csv"}
	mutations := []struct {
		name   string
		mutate func(header []byte)
	}{
		{"mode leading space", func(h []byte) { copy(h[100:108], []byte(" 000644\x00")) }},
		{"mode space terminator", func(h []byte) { copy(h[100:108], []byte("0000644 ")) }},
		{"mode short digits", func(h []byte) { copy(h[100:108], []byte{0, 0, 0, 0, 0, 0, 0, 0}); copy(h[100:108], []byte("000644")) }},
		{"size leading space", func(h []byte) { copy(h[124:136], []byte(" 00000000001\x00")) }},
		{"size embedded nul", func(h []byte) { copy(h[124:136], []byte{'0', '0', '0', '0', 0, '0', '0', '0', '0', '0', '1', 0}) }},
		{"checksum leading zero width violation", func(h []byte) { copy(h[148:156], []byte("0000000\x00")) }},
		{"checksum nul terminator", func(h []byte) { copy(h[148:156], []byte("000000\x00\x00")) }},
		{"checksum space padding", func(h []byte) { copy(h[148:156], []byte("000000  ")) }},
	}
	for _, mutation := range mutations {
		t.Run(mutation.name, func(t *testing.T) {
			archive := makeTDBTAR(t, validMembers, validOrder)
			header := append([]byte(nil), archive[:512]...)
			mutation.mutate(header)
			copy(archive[:512], header)
			if mutation.name != "checksum leading zero width violation" && mutation.name != "checksum nul terminator" && mutation.name != "checksum space padding" {
				fixTDBTARChecksum(archive[:512])
			}
			if _, err := ValidateTDBTAR1(bytes.NewReader(archive)); !errors.Is(err, ErrArtifactFormatUnsupported) {
				t.Fatalf("lenient octal form accepted: %v", err)
			}
		})
	}
}
