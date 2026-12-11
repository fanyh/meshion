package socket

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
)

// I2Framer 2 字节大端头：读侧分配封顶 64KB，上限即公网防线，故读侧无检查。
var I2Framer Framer = i2framer{}

const i2Limit = 1<<16 - 1

type i2framer struct{}

func (i2framer) ReadFrame(r *bufio.Reader) ([]byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	b := make([]byte, binary.BigEndian.Uint16(hdr[:]))
	if _, err := io.ReadFull(r, b); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF // 帧头已读，载荷缺失不是干净 EOF
		}
		return nil, err
	}
	return b, nil
}

func (i2framer) WriteFrame(payload []byte) (net.Buffers, error) {
	if len(payload) > i2Limit {
		return nil, ErrTooLarge
	}
	hdr := make([]byte, 2)
	binary.BigEndian.PutUint16(hdr, uint16(len(payload)))
	return net.Buffers{hdr, payload}, nil
}
