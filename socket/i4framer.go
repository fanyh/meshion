package socket

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
)

var I4Framer Framer = i4framer{}

type i4framer struct{}

func (i4framer) ReadFrame(r *bufio.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if uint64(n) > uint64(^uint(0)>>1) {
		return nil, ErrTooLarge // int 装不下，非业务限长
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return b, nil
}

func (i4framer) WriteFrame(payload []byte) (net.Buffers, error) {
	if uint64(len(payload)) > uint64(^uint32(0)) {
		return nil, ErrTooLarge
	}
	hdr := make([]byte, 4)
	binary.BigEndian.PutUint32(hdr, uint32(len(payload)))
	return net.Buffers{hdr, payload}, nil
}
