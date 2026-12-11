package prompart

import (
	"bytes"
	"crypto/rand"
	"errors"
	"io"
	"os"
)

const imageSectionBuffer = 2 << 20

// Buffer small variable-length sections and spill large ones. The spill is
// unlinked before use and is never visible to a reader or left after a kill.
type imageSection struct {
	buf  []byte
	file *os.File
	size uint32
}

func (s *imageSection) append(root *os.Root, data []byte) error {
	if uint64(s.size)+uint64(len(data)) > uint64(imageChunkEndMask) {
		return errIndexImage
	}
	if len(data) > imageSectionBuffer-len(s.buf) {
		if s.file == nil {
			name := ".index-section-" + rand.Text()
			f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
			if err != nil {
				return err
			}
			if err := root.Remove(name); err != nil {
				return errors.Join(err, f.Close())
			}
			s.file = f
		}
		if _, err := s.file.Write(s.buf); err != nil {
			return err
		}
		s.buf = s.buf[:0]
	}
	s.buf = append(s.buf, data...)
	s.size += uint32(len(data))
	return nil
}

func (s *imageSection) read() io.Reader {
	tail := bytes.NewReader(s.buf)
	if s.file == nil {
		return tail
	}
	stored := io.NewSectionReader(s.file, 0, int64(s.size)-int64(len(s.buf)))
	return io.MultiReader(stored, tail)
}

func (s *imageSection) close() error {
	if s.file != nil {
		return s.file.Close()
	}
	return nil
}
