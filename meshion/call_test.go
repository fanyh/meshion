package meshion

import (
	"sync/atomic"
	"testing"
	"time"
)

type gatedEcho struct {
	ActorBase
	gate chan struct{}
}

func (a *gatedEcho) OnInit() error {
	a.gate = make(chan struct{})
	return nil
}
func (a *gatedEcho) OnMessage(m *Message) {
	<-a.gate
	m.Ret(m.Msg, nil)
}

type tallyActor struct {
	ActorBase
	served atomic.Int64
}

func (a *tallyActor) OnInit() error { return nil }
func (a *tallyActor) OnMessage(m *Message) {
	a.served.Add(1)
	m.Ret(m.Msg, nil)
}

func TestRequestBasic(t *testing.T) {
	a := &gatedEcho{}
	h, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(h)
	close(a.gate)
	val, err := Call(h, "hi", time.Second)
	if err != nil || val != "hi" {
		t.Fatalf("CallWithTimeout = (%v, %v)", val, err)
	}
}

func TestRequestLateReplyDeadLetter(t *testing.T) {
	a := &gatedEcho{}
	h, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(h)
	if _, err := Call(h, "hi", 30*time.Millisecond); err != ErrTimeout {
		t.Fatalf("超时 = %v, want ErrTimeout", err)
	}
	close(a.gate)
	time.Sleep(50 * time.Millisecond)
	// 目标仍可用：同 key 的消息照常投递回包（编号若被误删，这里会误投/死信）
	if val, err := Call(h, "again", time.Second); err != nil || val != "again" {
		t.Fatalf("后续请求 = (%v, %v)：迟到回包污染了账本", val, err)
	}
}

// ABA:目标先回旧信再回新信,新等待者必须拿到新信。
type staleEcho struct {
	ActorBase
	held chan struct{}
	old  *Message
}

func (a *staleEcho) OnInit() error {
	a.held = make(chan struct{}, 1)
	return nil
}
func (a *staleEcho) OnMessage(m *Message) {
	switch m.Msg {
	case "hold":
		a.old = m
	case "release":
		a.old.Ret("stale", nil)
		m.Ret("fresh", nil)
	}
}

func TestStaleReplyNotMisdelivered(t *testing.T) {
	a := &staleEcho{}
	h, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(h)
	if _, err := Call(h, "hold", 30*time.Millisecond); err != ErrTimeout {
		t.Fatalf("hold = %v, want ErrTimeout", err)
	}
	if val, err := Call(h, "release", time.Second); err != nil || val != "fresh" {
		t.Fatalf("release = (%v, %v)：陈旧回包被误投给新等待者", val, err)
	}
}

func TestCallUnlimitedDeliversSlowReply(t *testing.T) {
	a := &gatedEcho{}
	h, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(h)
	go func() {
		time.Sleep(50 * time.Millisecond)
		close(a.gate)
	}()
	val, err := Call(h, "slow", 0)
	if err != nil || val != "slow" {
		t.Fatalf("Call(0) = (%v, %v), want slow/nil", val, err)
	}
}

type mute struct{ ActorBase }

func (a *mute) OnInit() error        { return nil }
func (a *mute) OnMessage(m *Message) {}

func TestCallUnlimitedSettledByDeath(t *testing.T) {
	h, err := New(&mute{})
	if err != nil {
		t.Fatal(err)
	}
	res := make(chan error, 1)
	go func() {
		_, err := Call(h, "x", 0)
		res <- err
	}()
	deadline := time.Now().Add(3 * time.Second)
	for len(res) == 0 {
		Kill(h)
		select {
		case err := <-res:
			if err != ErrNoService {
				t.Fatalf("死亡清算 = %v, want ErrNoService", err)
			}
			return
		case <-time.After(20 * time.Millisecond):
			if time.Now().After(deadline) {
				t.Fatal("死亡清算未解除无限时等待")
			}
		}
	}
}
