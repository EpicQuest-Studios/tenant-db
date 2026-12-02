package core

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// gcmHash is an incremental GHASH implementation scoped to one artifact. It
// exists because the standard library exposes only one-shot AEAD, while tdba1
// must stream multi-GiB artifacts. Its construction is validated against
// crypto/cipher.AEAD vectors in unit tests.
type gcmHash struct {
	h          [16]byte
	y          [16]byte
	pending    [16]byte
	pendingLen int
}

func newGCMHash(key [16]byte) *gcmHash {
	return &gcmHash{h: key}
}

func (g *gcmHash) update(p []byte) {
	for len(p) > 0 {
		n := copy(g.pending[g.pendingLen:], p)
		g.pendingLen += n
		p = p[n:]
		if g.pendingLen == 16 {
			g.block(g.pending[:])
			g.pendingLen = 0
		}
	}
}

func (g *gcmHash) padField() {
	if g.pendingLen == 0 {
		return
	}
	for i := g.pendingLen; i < 16; i++ {
		g.pending[i] = 0
	}
	g.block(g.pending[:])
	g.pendingLen = 0
}

func (g *gcmHash) block(block []byte) {
	for i := 0; i < 16; i++ {
		g.y[i] ^= block[i]
	}
	g.y = gcmMultiply(g.y, g.h)
}

func (g *gcmHash) sumWithLengths(aadLen, ciphertextLen uint64) [16]byte {
	g.padField()
	var lengthBlock [16]byte
	binary.BigEndian.PutUint64(lengthBlock[:8], aadLen*8)
	binary.BigEndian.PutUint64(lengthBlock[8:], ciphertextLen*8)
	g.update(lengthBlock[:])
	return g.y
}

// gcmMultiply multiplies in GF(2^128) using the GHASH polynomial. Bits are
// processed in the big-endian order specified by NIST SP 800-38D.
func gcmMultiply(x, y [16]byte) [16]byte {
	var z [16]byte
	v := x
	for i := 0; i < 128; i++ {
		bit := (y[i/8] >> uint(7-(i%8))) & 1
		if bit == 1 {
			for j := 0; j < 16; j++ {
				z[j] ^= v[j]
			}
		}
		lsb := v[15] & 1
		carry := byte(0)
		for j := 0; j < 16; j++ {
			nextCarry := v[j] & 1
			v[j] = (v[j] >> 1) | (carry << 7)
			carry = nextCarry
		}
		if lsb == 1 {
			v[0] ^= 0xe1
		}
	}
	return z
}

type gcmStreamState struct {
	ctr     cipher.Stream
	hash    *gcmHash
	tagMask [16]byte
	aadLen  uint64
	block   cipher.Block
}

func newGCMStreamState(key, nonce, aad []byte) (*gcmStreamState, error) {
	if len(key) != 32 {
		return nil, errors.New("AES-256-GCM key must be 32 bytes")
	}
	if len(nonce) != 12 {
		return nil, errors.New("AES-256-GCM nonce must be 12 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	var zeros [16]byte
	var h [16]byte
	block.Encrypt(h[:], zeros[:])

	var j0 [16]byte
	copy(j0[:12], nonce)
	j0[15] = 1
	var tagMask [16]byte
	block.Encrypt(tagMask[:], j0[:])

	iv := append([]byte(nil), nonce...)
	iv = append(iv, 0, 0, 0, 2)
	state := &gcmStreamState{
		ctr:     cipher.NewCTR(block, iv),
		hash:    newGCMHash(h),
		tagMask: tagMask,
		aadLen:  uint64(len(aad)),
		block:   block,
	}
	state.hash.update(aad)
	state.hash.padField()
	return state, nil
}

func (s *gcmStreamState) tag(ciphertextLen uint64) [16]byte {
	sum := s.hash.sumWithLengths(s.aadLen, ciphertextLen)
	var tag [16]byte
	for i := 0; i < 16; i++ {
		tag[i] = sum[i] ^ s.tagMask[i]
	}
	return tag
}

type gcmEncryptWriter struct {
	dst                      io.Writer
	state                    *gcmStreamState
	ciphertextLen            int64
	maxEncryptedPayloadBytes int64
	closed                   bool
}

func newGCMEncryptWriter(dst io.Writer, key, nonce, aad []byte) (*gcmEncryptWriter, error) {
	return newGCMEncryptWriterWithLimit(dst, key, nonce, aad, MaxTDBA1GCMEncryptedPayloadBytes)
}

func newGCMEncryptWriterWithLimit(dst io.Writer, key, nonce, aad []byte, maxEncryptedPayloadBytes int64) (*gcmEncryptWriter, error) {
	if err := validateEncryptedPayloadCap(maxEncryptedPayloadBytes); err != nil {
		return nil, err
	}
	state, err := newGCMStreamState(key, nonce, aad)
	if err != nil {
		return nil, err
	}
	return &gcmEncryptWriter{dst: dst, state: state, maxEncryptedPayloadBytes: maxEncryptedPayloadBytes}, nil
}

func effectiveEncryptedPayloadCap(configured int64) (int64, error) {
	if configured == 0 {
		return MaxTDBA1GCMEncryptedPayloadBytes, nil
	}
	if err := validateEncryptedPayloadCap(configured); err != nil {
		return 0, err
	}
	return configured, nil
}

func validateEncryptedPayloadCap(maxEncryptedPayloadBytes int64) error {
	if maxEncryptedPayloadBytes < 16 {
		return fmt.Errorf("AES-256-GCM encrypted payload cap must include the 16-byte tag")
	}
	if maxEncryptedPayloadBytes > MaxTDBA1GCMEncryptedPayloadBytes {
		return fmt.Errorf("AES-256-GCM encrypted payload cap exceeds the 32 GiB tdba1 v1 limit")
	}
	return nil
}

func ciphertextWouldExceedEncryptedPayloadCap(ciphertextLen, additional, maxEncryptedPayloadBytes int64) bool {
	// The capped encrypted payload is ciphertext || 16-byte-tag. Write the
	// comparison in this form so oversized chunks cannot overflow int64.
	return additional > maxEncryptedPayloadBytes-16-ciphertextLen
}

func (w *gcmEncryptWriter) Write(p []byte) (int, error) {
	if w.closed {
		return 0, errors.New("gcm writer is closed")
	}
	if len(p) == 0 {
		return 0, nil
	}
	if ciphertextWouldExceedEncryptedPayloadCap(w.ciphertextLen, int64(len(p)), w.maxEncryptedPayloadBytes) {
		return 0, NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.encrypt", "AES-256-GCM artifact payload exceeds 32 GiB", false)
	}
	ciphertext := make([]byte, len(p))
	w.state.ctr.XORKeyStream(ciphertext, p)
	n, err := writeFull(w.dst, ciphertext)
	if n > 0 {
		w.state.hash.update(ciphertext[:n])
		w.ciphertextLen += int64(n)
	}
	if err != nil {
		return n, err
	}
	return n, nil
}

// Close writes the trailing 16-byte tag. It does not close the underlying writer.
func (w *gcmEncryptWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	tag := w.state.tag(uint64(w.ciphertextLen))
	_, err := writeFull(w.dst, tag[:])
	return err
}

type gcmDecryptReader struct {
	src                      io.Reader
	state                    *gcmStreamState
	ciphertextLen            int64
	maxEncryptedPayloadBytes int64
	pending                  []byte
	plaintext                []byte
	finished                 bool
}

func newGCMDecryptReader(src io.Reader, key, nonce, aad []byte) (*gcmDecryptReader, error) {
	return newGCMDecryptReaderWithLimit(src, key, nonce, aad, MaxTDBA1GCMEncryptedPayloadBytes)
}

func newGCMDecryptReaderWithLimit(src io.Reader, key, nonce, aad []byte, maxEncryptedPayloadBytes int64) (*gcmDecryptReader, error) {
	if err := validateEncryptedPayloadCap(maxEncryptedPayloadBytes); err != nil {
		return nil, err
	}
	state, err := newGCMStreamState(key, nonce, aad)
	if err != nil {
		return nil, err
	}
	return &gcmDecryptReader{src: src, state: state, maxEncryptedPayloadBytes: maxEncryptedPayloadBytes}, nil
}

func (r *gcmDecryptReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for len(r.plaintext) == 0 {
		if r.finished {
			return 0, io.EOF
		}
		if err := r.fill(); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.plaintext)
	r.plaintext = r.plaintext[n:]
	return n, nil
}

func (r *gcmDecryptReader) fill() error {
	buf := make([]byte, 32*1024)
	n, readErr := r.src.Read(buf)
	if n > 0 {
		r.pending = append(r.pending, buf[:n]...)
	}
	if readErr != nil && readErr != io.EOF {
		return readErr
	}
	if readErr == io.EOF {
		return r.finish()
	}
	if len(r.pending) > 16 {
		processLen := len(r.pending) - 16
		ciphertext := append([]byte(nil), r.pending[:processLen]...)
		keep := append([]byte(nil), r.pending[processLen:]...)
		r.pending = keep
		if err := r.processNonFinal(ciphertext); err != nil {
			return err
		}
	}
	return nil
}

func (r *gcmDecryptReader) processNonFinal(ciphertext []byte) error {
	if len(ciphertext) == 0 {
		return nil
	}
	if ciphertextWouldExceedEncryptedPayloadCap(r.ciphertextLen, int64(len(ciphertext)), r.maxEncryptedPayloadBytes) {
		return NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.decrypt", "AES-256-GCM artifact payload exceeds 32 GiB", false)
	}
	plaintext := make([]byte, len(ciphertext))
	r.state.ctr.XORKeyStream(plaintext, ciphertext)
	r.state.hash.update(ciphertext)
	r.ciphertextLen += int64(len(ciphertext))
	r.plaintext = append(r.plaintext, plaintext...)
	return nil
}

func (r *gcmDecryptReader) finish() error {
	if len(r.pending) < 16 {
		return NewError(ErrorCodeArtifactCorrupt, "tdba1.decrypt", "encrypted artifact is missing its GCM tag", false)
	}
	ciphertextLen := len(r.pending) - 16
	ciphertext := append([]byte(nil), r.pending[:ciphertextLen]...)
	tag := append([]byte(nil), r.pending[ciphertextLen:]...)
	r.pending = nil
	if ciphertextWouldExceedEncryptedPayloadCap(r.ciphertextLen, int64(len(ciphertext)), r.maxEncryptedPayloadBytes) {
		return NewError(ErrorCodeArtifactFormatUnsupported, "tdba1.decrypt", "AES-256-GCM artifact payload exceeds 32 GiB", false)
	}

	plaintext := make([]byte, len(ciphertext))
	r.state.ctr.XORKeyStream(plaintext, ciphertext)
	r.state.hash.update(ciphertext)
	finalLen := r.ciphertextLen + int64(len(ciphertext))
	expected := r.state.tag(uint64(finalLen))
	if subtle.ConstantTimeCompare(expected[:], tag) != 1 {
		clearBytes(plaintext)
		return NewError(ErrorCodeArtifactCorrupt, "tdba1.decrypt", "artifact GCM authentication failed", false)
	}
	r.ciphertextLen = finalLen
	r.plaintext = append(r.plaintext, plaintext...)
	r.finished = true
	return nil
}

func writeFull(w io.Writer, p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		n, err := w.Write(p)
		if n > 0 {
			total += n
			p = p[n:]
		}
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrShortWrite
		}
	}
	return total, nil
}

func clearBytes(b []byte) {
	for i := range b {
		b[i] = 0
	}
}
