package cluster

import (
	"bytes"
	"encoding/gob"
	"errors"
	"time"

	"github.com/fanyh/meshion/meshion"
)

const (
	codeOK         int32 = 0
	codeNoService  int32 = 1
	codeTimeout    int32 = 2
	codeCallFailed int32 = 3
	codeBiz        int32 = 100
)

func Register(msgs ...any) {
	for _, m := range msgs {
		gob.Register(m)
	}
}

func init() {
	gob.Register(meshion.Handle(0))
}

type request struct {
	Session uint32        // Gob 线上 0 = Send 型
	Timeout time.Duration // 过线对端到期代答(Skynet 协议无此字段,编码时忽略)
	Target  any
	Msg     any
	Push    bool
}

type response struct {
	Session uint32
	Code    int32
	Text    string
	Val     any
}

type (
	routing struct {
		target  any
		msg     any
		timeout time.Duration
	}
	posting struct {
		target any
		msg    any
	}
)

func encode(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decode(b []byte, v any) error {
	return gob.NewDecoder(bytes.NewReader(b)).Decode(v)
}

func encodeErr(err error) (int32, string) {
	switch {
	case err == nil:
		return codeOK, ""
	case errors.Is(err, meshion.ErrNoService):
		return codeNoService, ""
	case errors.Is(err, meshion.ErrTimeout):
		return codeTimeout, ""
	case errors.Is(err, meshion.ErrCallFailed):
		return codeCallFailed, ""
	default:
		return codeBiz, err.Error()
	}
}

func decodeErr(code int32, text string) error {
	switch code {
	case codeOK:
		return nil
	case codeNoService:
		return meshion.ErrNoService
	case codeTimeout:
		return meshion.ErrTimeout
	case codeCallFailed:
		return meshion.ErrCallFailed
	default:
		return errors.New("cluster: remote: " + text)
	}
}
