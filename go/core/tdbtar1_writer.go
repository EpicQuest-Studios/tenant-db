package core

import (
	"context"
	"fmt"
	"io"
	"sort"
)

// TDBTAR1InputMember is one regular-file member input. Size must exactly match
// the bytes produced by Reader; deterministic member names are sorted by the
// producer, so callers do not have to pre-sort application tables.
type TDBTAR1InputMember struct {
	Name   string
	Size   int64
	Reader io.Reader
}

func writeTarOctal(dst []byte, value int64) {
	s := fmt.Sprintf("%0*o", len(dst)-1, value)
	copy(dst, s)
	dst[len(dst)-1] = 0
}

func writeTarChecksum(dst []byte, value int64) {
	copy(dst, []byte(fmt.Sprintf("%06o\x00 ", value)))
}

// WriteTDBTAR1 writes the strict deterministic POSIX ustar profile validated
// by ValidateTDBTAR1. It streams one member at a time, uses fixed-width octal
// fields, mode 0644, uid/gid zero, empty uname/gname, mtime zero, regular-file
// typeflag 0, exact padding, and two zero end blocks. Members are sorted
// bytewise by UTF-8 path before any payload bytes are consumed.
func WriteTDBTAR1(ctx context.Context, dst io.Writer, members []TDBTAR1InputMember) error {
	if dst == nil {
		return NewError(ErrorCodeArtifactFormatUnsupported, "tdbtar1.write", "nil tar destination", false)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ordered := append([]TDBTAR1InputMember(nil), members...)
	for _, member := range ordered {
		if !validTDBTAR1Name(member.Name) {
			return NewError(ErrorCodeArtifactFormatUnsupported, "tdbtar1.write", "tar member name violates tdbtar1 path rules", false)
		}
		if member.Size < 0 || member.Size >= TDBTAR1MemberSizeLimit {
			return NewError(ErrorCodeArtifactFormatUnsupported, "tdbtar1.write", "tar member size is not strictly below 8 GiB", false)
		}
		if member.Reader == nil {
			return NewError(ErrorCodeArtifactFormatUnsupported, "tdbtar1.write", "tar member reader is nil", false)
		}
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Name < ordered[j].Name })
	for i := 1; i < len(ordered); i++ {
		if ordered[i-1].Name == ordered[i].Name {
			return NewError(ErrorCodeArtifactFormatUnsupported, "tdbtar1.write", "duplicate tar member name", false)
		}
	}
	for _, member := range ordered {
		if err := ContextError("tdbtar1.write", ctx.Err()); err != nil {
			return err
		}
		var header [tarBlockSize]byte
		copy(header[:100], member.Name)
		writeTarOctal(header[100:108], 0644)
		writeTarOctal(header[108:116], 0)
		writeTarOctal(header[116:124], 0)
		writeTarOctal(header[124:136], member.Size)
		writeTarOctal(header[136:148], 0)
		header[156] = '0'
		copy(header[257:263], []byte("ustar\x00"))
		copy(header[263:265], []byte("00"))
		writeTarOctal(header[329:337], 0)
		writeTarOctal(header[337:345], 0)
		var sum int64
		for i, b := range header {
			if i >= 148 && i < 156 {
				sum += int64(' ')
			} else {
				sum += int64(b)
			}
		}
		writeTarChecksum(header[148:156], sum)
		if _, err := writeFull(contextWriter{ctx: ctx, w: dst}, header[:]); err != nil {
			return err
		}
		written, err := io.CopyN(contextWriter{ctx: ctx, w: dst}, member.Reader, member.Size)
		if err != nil {
			return WrapError(ErrorCodeArtifactCorrupt, "tdbtar1.write", "tar member payload is truncated", false, err)
		}
		if written != member.Size {
			return NewError(ErrorCodeArtifactCorrupt, "tdbtar1.write", "tar member payload length mismatch", false)
		}
		var extra [1]byte
		n, readErr := member.Reader.Read(extra[:])
		if n != 0 {
			return NewError(ErrorCodeArtifactCorrupt, "tdbtar1.write", "tar member reader produced more than its declared size", false)
		}
		if readErr != nil && readErr != io.EOF {
			return WrapError(ErrorCodeArtifactCorrupt, "tdbtar1.write", "cannot verify tar member end", false, readErr)
		}
		padding := (tarBlockSize - (member.Size % tarBlockSize)) % tarBlockSize
		if padding > 0 {
			if _, err := writeFull(contextWriter{ctx: ctx, w: dst}, make([]byte, padding)); err != nil {
				return err
			}
		}
	}
	if _, err := writeFull(contextWriter{ctx: ctx, w: dst}, make([]byte, 2*tarBlockSize)); err != nil {
		return err
	}
	return ContextError("tdbtar1.write", ctx.Err())
}
