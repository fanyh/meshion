package socket

import (
	"bufio"
	"bytes"
	"io"
	"net"
)

// LineFramer 按 \n 切；载荷含 \n 会被切成两帧。
var LineFramer Framer = lineFramer{}

var newline = []byte{'\n'}

type lineFramer struct{}

func (lineFramer) ReadFrame(r *bufio.Reader) ([]byte, error) {
	b, err := r.ReadBytes('\n')
	if err == io.EOF && len(b) != 0 {
		return nil, io.ErrUnexpectedEOF
	}
	return b, err // 残行不能当正常 EOF
}

func (lineFramer) WriteFrame(payload []byte) (net.Buffers, error) {
	if bytes.IndexByte(payload, '\n') >= 0 {
		return nil, ErrTooLarge
	}
	return net.Buffers{payload, newline}, nil
}
