// Package skynetcluster 实现 Skynet cluster 线上协议、分包/重组和 Lua 兼容载荷。
// 业务将 Protocol 显式传给 cluster.Start；cluster 本体不依赖本包。
package skynetcluster

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/fanyh/meshion/cluster"
	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

type Args []any

// Protocol 对齐 lua-cluster.c；原生包无 Timeout 字段，收到 Call 按不限时语义执行。
// 32 KiB 是分片尺寸，完整载荷仅受 uint32 长度限制。
var Protocol cluster.Protocol = skynetProtocol{}

const skynetPart = 0x8000

type skynetProtocol struct{}

func (skynetProtocol) ListenFramer() socket.Framer {
	return skynetSocketFramer{response: true}
}
func (skynetProtocol) ConnectFramer() socket.Framer { return skynetSocketFramer{} }

func appendSkynetPayload(dst []byte, v any) ([]byte, error) {
	if args, ok := v.(Args); ok {
		return appendSkynet(dst, args...)
	}
	return appendSkynet(dst, v)
}

func (skynetProtocol) EncodeRequest(r cluster.Request) ([]byte, error) {
	if r.Session == 0 || r.Session > 0x7fffffff {
		return nil, errors.New("cluster: Skynet request requires a positive int32 session")
	}
	b, err := skynetTargetHeader(r.Target, r.Session)
	if err != nil {
		return nil, err
	}
	headerSize := len(b)
	b, err = appendSkynetPayload(b, r.Msg)
	if err != nil {
		return nil, err
	}
	if uint64(len(b)-headerSize) > uint64(^uint32(0)) {
		return nil, socket.ErrTooLarge
	}
	if r.Push {
		b[0] |= 0x40 // 内部完整包标记；WriteFrame 转成原生单包 push 或 multi push
	}
	return b, nil
}

func skynetTargetHeader(target any, session uint32) ([]byte, error) {
	switch addr := target.(type) {
	case meshion.Handle:
		b := make([]byte, 9)
		binary.LittleEndian.PutUint32(b[1:5], uint32(addr))
		binary.LittleEndian.PutUint32(b[5:9], session)
		return b, nil
	case string:
		if len(addr) == 0 || len(addr) > 255 {
			return nil, fmt.Errorf("cluster: Skynet target name length must be 1..255, got %d", len(addr))
		}
		b := make([]byte, 6+len(addr))
		b[0], b[1] = 0x80, byte(len(addr))
		copy(b[2:], addr)
		binary.LittleEndian.PutUint32(b[2+len(addr):], session)
		return b, nil
	default:
		return nil, fmt.Errorf("cluster: Skynet target must be meshion.Handle or string, got %T", target)
	}
}

func (skynetProtocol) EncodeResponse(r cluster.Response) ([]byte, error) {
	b := make([]byte, 5)
	binary.LittleEndian.PutUint32(b, r.Session)
	if r.Err != nil {
		text := r.Err.Error()
		if len(text) > skynetPart {
			text = text[:skynetPart] // 原生 Skynet 错误包截断规则，不是业务成功载荷的限制
		}
		return append(b, text...), nil
	}
	b[4] = 1
	b, err := appendSkynetPayload(b, r.Val)
	if err != nil {
		return nil, err
	}
	if uint64(len(b)-5) > uint64(^uint32(0)) {
		return nil, socket.ErrTooLarge
	}
	return b, nil
}

type skynetSocketFramer struct{ response bool }

func (skynetSocketFramer) ReadFrame(r *bufio.Reader) ([]byte, error) {
	return socket.I2Framer.ReadFrame(r)
}
func (f skynetSocketFramer) WriteFrame(b []byte) (net.Buffers, error) {
	if f.response {
		return skynetResponseFrames(b)
	}
	return skynetRequestFrames(b)
}

func skynetPhysical(body []byte) net.Buffers {
	header := make([]byte, 2)
	binary.BigEndian.PutUint16(header, uint16(len(body)))
	return net.Buffers{header, body}
}

func skynetRequestHeader(b []byte) (target any, session uint32, payload []byte, push bool, err error) {
	if len(b) == 0 {
		err = errors.New("cluster: empty Skynet request")
		return
	}
	switch b[0] &^ 0x40 {
	case 0:
		if len(b) < 9 {
			err = errors.New("cluster: short Skynet handle request")
			return
		}
		target = meshion.Handle(binary.LittleEndian.Uint32(b[1:5]))
		session = binary.LittleEndian.Uint32(b[5:9])
		payload = b[9:]
	case 0x80:
		if len(b) < 2 || b[1] == 0 || len(b) < 6+int(b[1]) {
			err = errors.New("cluster: short Skynet named request")
			return
		}
		n := int(b[1])
		target = string(b[2 : 2+n])
		session = binary.LittleEndian.Uint32(b[2+n : 6+n])
		payload = b[6+n:]
	default:
		err = fmt.Errorf("cluster: invalid Skynet request type %#x", b[0])
		return
	}
	push = b[0]&0x40 != 0 || session == 0
	return
}

func skynetRequestFrames(b []byte) (net.Buffers, error) {
	_, session, payload, push, err := skynetRequestHeader(b)
	if err != nil {
		return nil, err
	}
	if uint64(len(payload)) > uint64(^uint32(0)) {
		return nil, socket.ErrTooLarge
	}
	headerSize := len(b) - len(payload)
	if len(payload) < skynetPart {
		h := append([]byte(nil), b[:headerSize]...)
		h[0] &^= 0x40
		if push {
			binary.LittleEndian.PutUint32(h[headerSize-4:], 0)
		}
		length := make([]byte, 2)
		binary.BigEndian.PutUint16(length, uint16(headerSize+len(payload)))
		return net.Buffers{length, h, payload}, nil
	}
	begin := make([]byte, headerSize+4)
	copy(begin, b[:headerSize])
	begin[0] = b[0] | 1 // 0x01/0x41/0x81/0xc1
	binary.LittleEndian.PutUint32(begin[headerSize:], uint32(len(payload)))
	bufs := skynetPhysical(begin)
	for len(payload) > 0 {
		n := min(len(payload), skynetPart)
		h := make([]byte, 7) // 2B size + type + 4B session
		binary.BigEndian.PutUint16(h, uint16(n+5))
		h[2] = 2
		if n == len(payload) {
			h[2] = 3
		}
		binary.LittleEndian.PutUint32(h[3:], session)
		bufs = append(bufs, h, payload[:n])
		payload = payload[n:]
	}
	return bufs, nil
}

func skynetResponseFrames(b []byte) (net.Buffers, error) {
	if len(b) < 5 || b[4] > 1 {
		return nil, errors.New("cluster: invalid complete Skynet response")
	}
	payload := b[5:]
	if uint64(len(payload)) > uint64(^uint32(0)) {
		return nil, socket.ErrTooLarge
	}
	if b[4] == 0 || len(payload) <= skynetPart {
		if len(b) > 65535 {
			return nil, socket.ErrTooLarge
		}
		return skynetPhysical(b), nil
	}
	begin := make([]byte, 9)
	copy(begin, b[:5])
	begin[4] = 2
	binary.LittleEndian.PutUint32(begin[5:], uint32(len(payload)))
	bufs := skynetPhysical(begin)
	for len(payload) > 0 {
		n := min(len(payload), skynetPart)
		h := make([]byte, 7)
		binary.BigEndian.PutUint16(h, uint16(n+5))
		copy(h[2:6], b[:4])
		h[6] = 3
		if n == len(payload) {
			h[6] = 4
		}
		bufs = append(bufs, h, payload[:n])
		payload = payload[n:]
	}
	return bufs, nil
}

type skynetMultipart struct {
	target any
	push   bool
	total  uint32
	data   []byte
}

func (p *skynetMultipart) append(b []byte, last bool) error {
	if uint64(len(p.data))+uint64(len(b)) > uint64(p.total) {
		return errors.New("cluster: Skynet fragments exceed declared size")
	}
	p.data = append(p.data, b...)
	if last && uint64(len(p.data)) != uint64(p.total) {
		return errors.New("cluster: incomplete Skynet multipart")
	}
	return nil
}

type skynetParts map[uint32]*skynetMultipart

func (ps skynetParts) begin(session, total uint32) (*skynetMultipart, error) {
	if _, exists := ps[session]; exists {
		return nil, errors.New("cluster: duplicate Skynet multipart session")
	}
	p := &skynetMultipart{total: total}
	ps[session] = p
	return p, nil
}

func (ps skynetParts) fragment(session uint32, data []byte, last bool) (*skynetMultipart, error) {
	p := ps[session]
	if p == nil {
		return nil, errors.New("cluster: Skynet fragment without begin")
	}
	if err := p.append(data, last); err != nil {
		delete(ps, session)
		return nil, err
	}
	if !last {
		return nil, nil
	}
	delete(ps, session)
	return p, nil
}

func skynetDecodedRequest(target any, session uint32, push bool, payload []byte) (*cluster.Request, error) {
	args, err := unpackSkynet(payload)
	if err != nil {
		return nil, err
	}
	if addr, ok := target.(meshion.Handle); ok && addr == 0 {
		if push || len(args) != 1 {
			return nil, errors.New("cluster: invalid Skynet name query")
		}
		name, ok := args[0].(string)
		if !ok {
			return nil, errors.New("cluster: Skynet name query requires a string")
		}
		target = cluster.NameQuery(name)
	} else if name, ok := target.(string); ok && strings.HasPrefix(name, "@") {
		target = strings.TrimPrefix(name, "@") // cluster.register 名字对应 Meshion 的 actor Alias
	}
	return &cluster.Request{Target: target, Session: session, Push: push, Msg: Args(args)}, nil
}

func (skynetProtocol) NewRequestDecoder() func([]byte) (*cluster.Request, error) {
	parts := skynetParts{}
	return func(b []byte) (*cluster.Request, error) {
		if len(b) == 0 {
			return nil, errors.New("cluster: empty Skynet request")
		}
		switch b[0] {
		case 4:
			return nil, nil // trace 是控制帧，不当作业务请求
		case 0, 0x80:
			target, session, payload, push, err := skynetRequestHeader(b)
			if err != nil {
				return nil, err
			}
			return skynetDecodedRequest(target, session, push, payload)
		case 1, 0x41, 0x81, 0xc1:
			return nil, parts.beginRequest(b)
		case 2, 3:
			return parts.requestFragment(b)
		default:
			return nil, fmt.Errorf("cluster: unsupported Skynet request type %#x", b[0])
		}
	}
}

func (ps skynetParts) beginRequest(b []byte) error {
	h := append([]byte(nil), b...)
	h[0] &^= 1
	target, session, size, push, err := skynetRequestHeader(h)
	if err != nil || len(size) != 4 {
		return errors.New("cluster: invalid Skynet multipart begin")
	}
	p, err := ps.begin(session, binary.LittleEndian.Uint32(size))
	if err != nil {
		return err
	}
	p.target, p.push = target, push
	return nil
}

func (ps skynetParts) requestFragment(b []byte) (*cluster.Request, error) {
	if len(b) < 5 {
		return nil, errors.New("cluster: short Skynet multipart fragment")
	}
	session := binary.LittleEndian.Uint32(b[1:5])
	p, err := ps.fragment(session, b[5:], b[0] == 3)
	if p == nil {
		return nil, err
	}
	return skynetDecodedRequest(p.target, session, p.push, p.data)
}

func skynetDecodedResponse(session uint32, payload []byte) (*cluster.Response, error) {
	args, err := unpackSkynet(payload)
	if err != nil {
		return nil, err
	}
	return &cluster.Response{Session: session, Val: Args(args)}, nil
}

func (skynetProtocol) NewResponseDecoder() func([]byte) (*cluster.Response, error) {
	parts := skynetParts{}
	return func(b []byte) (*cluster.Response, error) {
		if len(b) < 5 {
			return nil, errors.New("cluster: short Skynet response")
		}
		session := binary.LittleEndian.Uint32(b[:4])
		switch b[4] {
		case 0:
			delete(parts, session)
			return &cluster.Response{Session: session, Err: errors.New("cluster: remote: " + string(b[5:]))}, nil
		case 1:
			return skynetDecodedResponse(session, b[5:])
		case 2:
			return nil, parts.beginResponse(b, session)
		case 3, 4:
			return parts.responseFragment(b, session)
		default:
			return nil, fmt.Errorf("cluster: unsupported Skynet response type %d", b[4])
		}
	}
}

func (ps skynetParts) beginResponse(b []byte, session uint32) error {
	if len(b) != 9 {
		return errors.New("cluster: invalid Skynet response begin")
	}
	_, err := ps.begin(session, binary.LittleEndian.Uint32(b[5:]))
	return err
}

func (ps skynetParts) responseFragment(b []byte, session uint32) (*cluster.Response, error) {
	p, err := ps.fragment(session, b[5:], b[4] == 4)
	if p == nil {
		return nil, err
	}
	return skynetDecodedResponse(session, p.data)
}
