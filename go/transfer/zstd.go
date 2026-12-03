package transfer

import (
	"errors"
	"io"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/klauspost/compress/zstd"
)

// zstdCodec is the production streaming zstd hook. It lives outside core so
// core retains zero external dependencies while embedded/controlplane artifact
// pipelines can use real zstd compression.
type zstdCodec struct{}

func (zstdCodec) NewWriter(dst io.Writer) (io.WriteCloser, error) {
	// node:zlib does not emit klauspost's single-byte RLE block form for very
	// repetitive plaintext. The strict stream transformer below rewrites only
	// that block representation into the compressed-literals representation used
	// by the shared TypeScript implementation, preserving byte parity while
	// retaining ordinary streaming compression for all other blocks.
	transformed := newZstdCompressedBlockWriter(dst)
	encoder, err := zstd.NewWriter(transformed, zstd.WithEncoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	return &zstdTransformingWriter{encoder: encoder, transformed: transformed}, nil
}

type zstdTransformingWriter struct {
	encoder     *zstd.Encoder
	transformed *zstdCompressedBlockWriter
}

func (w *zstdTransformingWriter) Write(p []byte) (int, error) {
	return w.encoder.Write(p)
}

func (w *zstdTransformingWriter) Close() error {
	closeErr := w.encoder.Close()
	if err := w.transformed.finish(); closeErr == nil && err != nil {
		closeErr = err
	}
	return closeErr
}

type zstdCompressedBlockState uint8

const (
	zstdCompressedStateMagic zstdCompressedBlockState = iota
	zstdCompressedStateDescriptor
	zstdCompressedStateFrameHeader
	zstdCompressedStateBlockHeader
	zstdCompressedStateBlockContent
	zstdCompressedStateChecksum
	zstdCompressedStateDone
)

type zstdCompressedBlockWriter struct {
	dst                   io.Writer
	state                 zstdCompressedBlockState
	small                 [18]byte
	smallLength           int
	smallNeeded           int
	remainingBlockContent int
	lastBlock             bool
	contentChecksum       bool
	rleBlock              bool
	err                   error
}

func newZstdCompressedBlockWriter(dst io.Writer) *zstdCompressedBlockWriter {
	return &zstdCompressedBlockWriter{dst: dst, state: zstdCompressedStateMagic, smallNeeded: 4}
}

func (w *zstdCompressedBlockWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	consumed := 0
	for consumed < len(p) {
		if w.state == zstdCompressedStateDone {
			w.err = errors.New("zstd payload has trailing bytes after its single data frame")
			return consumed, w.err
		}
		if w.state == zstdCompressedStateBlockContent {
			count := min(w.remainingBlockContent, len(p)-consumed)
			chunk := p[consumed : consumed+count]
			if w.rleBlock {
				for _, value := range chunk {
					if err := w.writeAll([]byte{value, 0}); err != nil {
						w.err = err
						return consumed, err
					}
					consumed++
					w.remainingBlockContent--
				}
			} else {
				if err := w.writeAll(chunk); err != nil {
					w.err = err
					return consumed, err
				}
				consumed += count
				w.remainingBlockContent -= count
			}
			if w.remainingBlockContent == 0 {
				w.finishBlock()
			}
			continue
		}

		count := min(w.smallNeeded-w.smallLength, len(p)-consumed)
		copy(w.small[w.smallLength:], p[consumed:consumed+count])
		w.smallLength += count
		consumed += count
		if w.smallLength == w.smallNeeded {
			if err := w.processSmallInput(); err != nil {
				w.err = err
				return consumed, err
			}
		}
	}
	return consumed, nil
}

func (w *zstdCompressedBlockWriter) finish() error {
	if w.err != nil {
		return w.err
	}
	if w.state != zstdCompressedStateDone {
		return errors.New("zstd payload is truncated before the end of its single data frame")
	}
	return nil
}

func (w *zstdCompressedBlockWriter) resetSmallInput(state zstdCompressedBlockState, needed int) {
	w.state = state
	w.smallLength = 0
	w.smallNeeded = needed
}

func (w *zstdCompressedBlockWriter) processSmallInput() error {
	switch w.state {
	case zstdCompressedStateMagic:
		if w.small[0] != 0x28 || w.small[1] != 0xb5 || w.small[2] != 0x2f || w.small[3] != 0xfd {
			return errors.New("zstd payload does not start with the zstd data-frame magic number")
		}
		if err := w.writeAll(w.small[:w.smallLength]); err != nil {
			return err
		}
		w.resetSmallInput(zstdCompressedStateDescriptor, 1)
		return nil
	case zstdCompressedStateDescriptor:
		descriptor := w.small[0]
		if descriptor&0x08 != 0 {
			return errors.New("zstd frame header reserved bit is nonzero")
		}
		frameContentSizeFlag := descriptor >> 6
		singleSegment := descriptor&0x20 != 0
		w.contentChecksum = descriptor&0x04 != 0
		dictionaryIDFlag := descriptor & 0x03
		dictionaryIDLength := 0
		switch dictionaryIDFlag {
		case 1:
			dictionaryIDLength = 1
		case 2:
			dictionaryIDLength = 2
		case 3:
			dictionaryIDLength = 4
		}
		frameContentSizeLength := 0
		switch frameContentSizeFlag {
		case 0:
			if singleSegment {
				frameContentSizeLength = 1
			}
		case 1:
			frameContentSizeLength = 2
		case 2:
			frameContentSizeLength = 4
		case 3:
			frameContentSizeLength = 8
		}
		windowDescriptorLength := 1
		if singleSegment {
			windowDescriptorLength = 0
		}
		if err := w.writeAll(w.small[:w.smallLength]); err != nil {
			return err
		}
		remainingHeaderLength := windowDescriptorLength + dictionaryIDLength + frameContentSizeLength
		if remainingHeaderLength == 0 {
			w.resetSmallInput(zstdCompressedStateBlockHeader, 3)
		} else {
			w.resetSmallInput(zstdCompressedStateFrameHeader, remainingHeaderLength)
		}
		return nil
	case zstdCompressedStateFrameHeader:
		if err := w.writeAll(w.small[:w.smallLength]); err != nil {
			return err
		}
		w.resetSmallInput(zstdCompressedStateBlockHeader, 3)
		return nil
	case zstdCompressedStateBlockHeader:
		return w.processBlockHeader()
	case zstdCompressedStateChecksum:
		if err := w.writeAll(w.small[:w.smallLength]); err != nil {
			return err
		}
		w.state = zstdCompressedStateDone
		return nil
	default:
		return errors.New("invalid strict zstd transformer state")
	}
}

func (w *zstdCompressedBlockWriter) processBlockHeader() error {
	blockHeader := uint32(w.small[0]) | uint32(w.small[1])<<8 | uint32(w.small[2])<<16
	w.lastBlock = blockHeader&1 != 0
	blockType := (blockHeader >> 1) & 0x03
	blockSize := int(blockHeader >> 3)
	if blockType == 3 {
		return errors.New("zstd block type is reserved")
	}
	w.rleBlock = blockType == 1
	if !w.rleBlock {
		if err := w.writeAll(w.small[:w.smallLength]); err != nil {
			return err
		}
		w.remainingBlockContent = blockSize
	} else {
		literalsHeader := rleZstdLiteralsHeader(blockSize)
		contentLength := len(literalsHeader) + 2
		last := uint32(0)
		if w.lastBlock {
			last = 1
		}
		transformedHeader := uint32(contentLength)<<3 | uint32(2)<<1 | last
		out := []byte{byte(transformedHeader), byte(transformedHeader >> 8), byte(transformedHeader >> 16)}
		out = append(out, literalsHeader...)
		if err := w.writeAll(out); err != nil {
			return err
		}
		w.remainingBlockContent = 1
	}
	w.smallLength = 0
	w.smallNeeded = 3
	if w.remainingBlockContent == 0 {
		w.finishBlock()
	} else {
		w.state = zstdCompressedStateBlockContent
	}
	return nil
}

func (w *zstdCompressedBlockWriter) finishBlock() {
	w.rleBlock = false
	if !w.lastBlock {
		w.resetSmallInput(zstdCompressedStateBlockHeader, 3)
		return
	}
	if w.contentChecksum {
		w.resetSmallInput(zstdCompressedStateChecksum, 4)
	} else {
		w.state = zstdCompressedStateDone
	}
}

func (w *zstdCompressedBlockWriter) writeAll(p []byte) error {
	for len(p) > 0 {
		n, err := w.dst.Write(p)
		if n > 0 {
			p = p[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func rleZstdLiteralsHeader(size int) []byte {
	const literalsBlockRLE = 1
	switch {
	case size < 16:
		return []byte{byte(literalsBlockRLE | size<<3)}
	case size < 4096:
		value := literalsBlockRLE | 1<<2 | size<<4
		return []byte{byte(value), byte(value >> 8)}
	default:
		value := literalsBlockRLE | 3<<2 | size<<4
		return []byte{byte(value), byte(value >> 8), byte(value >> 16)}
	}
}

func (zstdCodec) NewReader(src io.Reader) (io.ReadCloser, error) {
	decoder, err := zstd.NewReader(src, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	return decoder.IOReadCloser(), nil
}

// EnsureZstdCodec registers the production codec when the process has not
// already installed a certified implementation. Registration conflicts are
// intentionally ignored so conformance harnesses may install byte-compatible
// fixture codecs before constructing the transport.
func EnsureZstdCodec() {
	_ = core.RegisterCompressionCodec(string(core.ArtifactCompressionZstd), zstdCodec{})
}
