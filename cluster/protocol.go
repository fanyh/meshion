package cluster

import "github.com/fanyh/meshion/socket"

// 等待超时/取消只存在于本地,不上线,不取消远端执行。
type Request = request

type NameQuery string

type Response struct {
	Session uint32
	Val     any
	Err     error
}

type Protocol interface {
	ListenFramer() socket.Framer
	ConnectFramer() socket.Framer
	EncodeRequest(Request) ([]byte, error)
	EncodeResponse(Response) ([]byte, error)
	NewRequestDecoder() func([]byte) (*Request, error)
	NewResponseDecoder() func([]byte) (*Response, error)
}

var GobProtocol Protocol = gobProtocol{}

type gobProtocol struct{}

func (gobProtocol) ListenFramer() socket.Framer  { return socket.I4Framer }
func (gobProtocol) ConnectFramer() socket.Framer { return socket.I4Framer }
func (gobProtocol) EncodeRequest(r Request) ([]byte, error) {
	if r.Push {
		r.Session = 0
	}
	return encode(r)
}
func (gobProtocol) EncodeResponse(r Response) ([]byte, error) {
	code, text := encodeErr(r.Err)
	return encode(response{Session: r.Session, Code: code, Text: text, Val: r.Val})
}
func (gobProtocol) NewRequestDecoder() func([]byte) (*Request, error) {
	return func(data []byte) (*Request, error) {
		var r Request
		if err := decode(data, &r); err != nil {
			return nil, err
		}
		r.Push = r.Session == 0
		return &r, nil
	}
}
func (gobProtocol) NewResponseDecoder() func([]byte) (*Response, error) {
	return func(data []byte) (*Response, error) {
		var r response
		if err := decode(data, &r); err != nil {
			return nil, err
		}
		return &Response{Session: r.Session, Val: r.Val, Err: decodeErr(r.Code, r.Text)}, nil
	}
}
