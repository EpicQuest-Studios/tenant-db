package core

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"strings"
)

const (
	// TDBTAR1MemberSizeLimit is the exclusive 8 GiB member-size bound.
	TDBTAR1MemberSizeLimit int64 = 8589934592
	tarBlockSize                 = 512
)

// TDBTAR1Member describes one validated deterministic regular-file member.
type TDBTAR1Member struct {
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	Sha256 string `json:"sha256"`
}

// ValidateTDBTAR1 strictly validates the deterministic POSIX.1-1988 ustar
// profile required by SPEC.md §5.5. It streams member bytes, validates headers,
// padding, ordering, and exact terminal zero blocks, and returns member metadata
// with content digests. Nonconforming input is rejected rather than interpreted.
func ValidateTDBTAR1(r io.Reader) ([]TDBTAR1Member, error) {
	if r == nil {
		return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdbtar1.validate", "nil tar stream", false)
	}
	members := make([]TDBTAR1Member, 0)
	previousName := ""
	zeroBlocks := 0
	for {
		var block [tarBlockSize]byte
		_, err := io.ReadFull(r, block[:])
		if err != nil {
			return nil, WrapError(ErrorCodeArtifactCorrupt, "tdbtar1.validate", "truncated tar header", false, err)
		}
		if isZeroBlock(block[:]) {
			zeroBlocks++
			if zeroBlocks == 2 {
				break
			}
			continue
		}
		if zeroBlocks != 0 {
			return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdbtar1.validate", "data found between tar end blocks", false)
		}

		member, size, err := parseTDBTAR1Header(block[:])
		if err != nil {
			return nil, err
		}
		if previousName != "" && member.Name <= previousName {
			return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdbtar1.validate", "tar members are not sorted bytewise by UTF-8 path", false)
		}
		previousName = member.Name

		hash := sha256.New()
		remaining := size
		buf := make([]byte, 32*1024)
		for remaining > 0 {
			chunk := int64(len(buf))
			if remaining < chunk {
				chunk = remaining
			}
			if _, err := io.ReadFull(r, buf[:chunk]); err != nil {
				return nil, WrapError(ErrorCodeArtifactCorrupt, "tdbtar1.validate", "truncated tar member payload", false, err)
			}
			_, _ = hash.Write(buf[:chunk])
			remaining -= chunk
		}
		padding := (tarBlockSize - (size % tarBlockSize)) % tarBlockSize
		if padding > 0 {
			pad := make([]byte, padding)
			if _, err := io.ReadFull(r, pad); err != nil {
				return nil, WrapError(ErrorCodeArtifactCorrupt, "tdbtar1.validate", "truncated tar member padding", false, err)
			}
			if !isZeroBlock(pad) {
				return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdbtar1.validate", "tar member padding is not zero", false)
			}
		}
		member.Sha256 = hex.EncodeToString(hash.Sum(nil))
		members = append(members, member)
	}

	var extra [1]byte
	for {
		n, err := r.Read(extra[:])
		if n != 0 {
			return nil, NewError(ErrorCodeArtifactFormatUnsupported, "tdbtar1.validate", "trailing bytes after tar end blocks", false)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, WrapError(ErrorCodeArtifactCorrupt, "tdbtar1.validate", "cannot verify tar stream termination", false, err)
		}
	}
	return members, nil
}

func isZeroBlock(block []byte) bool {
	for _, b := range block {
		if b != 0 {
			return false
		}
	}
	return true
}

func parseTDBTAR1Header(block []byte) (TDBTAR1Member, int64, error) {
	fail := func(message string) (TDBTAR1Member, int64, error) {
		return TDBTAR1Member{}, 0, NewError(ErrorCodeArtifactFormatUnsupported, "tdbtar1.validate", message, false)
	}
	if !bytes.Equal(block[257:263], []byte("ustar\x00")) {
		return fail("tar magic is not ustar")
	}
	if !bytes.Equal(block[263:265], []byte("00")) {
		return fail("tar version is not 00")
	}
	if block[156] != '0' {
		return fail("tar typeflag is not regular-file typeflag 0")
	}
	if !isZeroBytes(block[157:257]) {
		return fail("tar linkname is not empty")
	}
	if !isZeroBytes(block[265:297]) || !isZeroBytes(block[297:329]) {
		return fail("tar uname/gname are not empty")
	}
	if !isZeroBytes(block[345:512]) {
		return fail("tar prefix/padding extension is not empty")
	}

	storedChecksum, err := parseTarChecksum(block[148:156])
	if err != nil {
		return fail("tar checksum field is malformed")
	}
	var sum int64
	for i, b := range block {
		if i >= 148 && i < 156 {
			sum += int64(' ')
		} else {
			sum += int64(b)
		}
	}
	if storedChecksum != sum {
		return fail("tar header checksum mismatch")
	}

	mode, err := parseTarOctal(block[100:108])
	if err != nil || mode != 0644 {
		return fail("tar mode is not 0644")
	}
	uid, err := parseTarOctal(block[108:116])
	if err != nil || uid != 0 {
		return fail("tar uid is not zero")
	}
	gid, err := parseTarOctal(block[116:124])
	if err != nil || gid != 0 {
		return fail("tar gid is not zero")
	}
	size, err := parseTarOctal(block[124:136])
	if err != nil {
		return fail("tar size field is malformed")
	}
	if size < 0 || size >= TDBTAR1MemberSizeLimit {
		return fail("tar member size is not strictly below 8 GiB")
	}
	mtime, err := parseTarOctal(block[136:148])
	if err != nil || mtime != 0 {
		return fail("tar mtime is not zero")
	}
	devmajor, err := parseTarOctal(block[329:337])
	if err != nil || devmajor != 0 {
		return fail("tar devmajor is not zero")
	}
	devminor, err := parseTarOctal(block[337:345])
	if err != nil || devminor != 0 {
		return fail("tar devminor is not zero")
	}

	name, err := tarName(block[:100])
	if err != nil || !validTDBTAR1Name(name) {
		return fail("tar member name violates tdbtar1 path rules")
	}
	return TDBTAR1Member{Name: name, Size: size}, size, nil
}

func isZeroBytes(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}

// parseTarOctal parses the deterministic tdbtar1 numeric-field form: exactly
// width-1 octal digits followed by one NUL byte. Every digit position must be
// occupied, so values are fixed-width and zero-padded; POSIX-lenient leading
// spaces, space terminators, and embedded NUL padding are rejected.
func parseTarOctal(field []byte) (int64, error) {
	if len(field) < 2 || field[len(field)-1] != 0 {
		return 0, fmt.Errorf("octal field is not NUL-terminated")
	}
	var value int64
	for i := 0; i < len(field)-1; i++ {
		if field[i] < '0' || field[i] > '7' {
			return 0, fmt.Errorf("octal field contains a non-octal digit")
		}
		value = value*8 + int64(field[i]-'0')
	}
	return value, nil
}

// parseTarChecksum parses the standard ustar checksum field exactly: six
// zero-padded octal digits, one NUL byte, and one trailing space.
func parseTarChecksum(field []byte) (int64, error) {
	if len(field) != 8 || field[6] != 0 || field[7] != ' ' {
		return 0, fmt.Errorf("checksum field is not six octal digits plus NUL and space")
	}
	var value int64
	for i := 0; i < 6; i++ {
		if field[i] < '0' || field[i] > '7' {
			return 0, fmt.Errorf("checksum field contains a non-octal digit")
		}
		value = value*8 + int64(field[i]-'0')
	}
	return value, nil
}

func tarName(field []byte) (string, error) {
	end := bytes.IndexByte(field, 0)
	if end < 0 {
		return "", fmt.Errorf("unterminated tar name")
	}
	if !isZeroBytes(field[end:]) {
		return "", fmt.Errorf("tar name has embedded data after NUL")
	}
	return string(field[:end]), nil
}

func validTDBTAR1Name(name string) bool {
	if len(name) < 1 || len(name) > 100 || name[0] == '/' || name[0] == '.' {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '/' || c == '-' {
			continue
		}
		return false
	}
	parts := strings.Split(name, "/")
	for _, part := range parts {
		if part == "" || part == ".." {
			return false
		}
	}
	return true
}
