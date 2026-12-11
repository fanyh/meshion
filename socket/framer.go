package socket

import (
	"bufio"
	"net"
)

// Framer 实现必须无状态（预设共享单实例）；EOF 只表示帧边界上的读结束，截断帧须返回 ErrUnexpectedEOF。
type Framer interface {
	ReadFrame(r *bufio.Reader) ([]byte, error)
	WriteFrame(payload []byte) (net.Buffers, error)
}
