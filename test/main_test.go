package meshion_test

import (
	"os"
	"testing"

	"github.com/fanyh/meshion/meshion"
)

func TestMain(m *testing.M) {
	meshion.Start(nil, nil)
	go func() { os.Exit(m.Run()) }()
	meshion.Run()
}

// pong 测试用 actor：Session>0 回 "pong:<msg>"，"bad" 回业务错误，
// 其余消息（含 int）不回——供漏回/超时用例。
type pong struct {
	meshion.ActorBase
	got      chan any
	released chan struct{}
}

func (a *pong) OnInit() error { return nil }

func (a *pong) OnMessage(msg *meshion.Message) {
	switch v := msg.Msg.(type) {
	case string:
		if v == "bad" {
			msg.Ret(nil, errRejected)
			return
		}
		msg.Ret("pong:"+v, nil)
	}
	select {
	case a.got <- msg.Msg:
	default:
	}
}

func (a *pong) OnSignal(msg *meshion.Message) { a.got <- msg.Msg }

func (a *pong) OnRelease() error { close(a.released); return nil }

var errRejected = &rejErr{}

type rejErr struct{}

func (*rejErr) Error() string { return "rejected" }

func newPong(t *testing.T) *pong {
	t.Helper()
	return &pong{got: make(chan any, 128), released: make(chan struct{})}
}

func mustNew(t *testing.T, a meshion.Actor) meshion.Handle {
	t.Helper()
	h, err := meshion.New(a)
	if err != nil {
		t.Fatalf("New(%T): %v", a, err)
	}
	return h
}
