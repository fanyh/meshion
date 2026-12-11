package meshion_test

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fanyh/meshion/meshion"
)

func TestNewBindSelf(t *testing.T) {
	a := newPong(t)
	h := mustNew(t, a)
	if a.Self() != h {
		t.Fatalf("Self() = %v, want %v（New 返回的同一 Handle）", a.Self(), h)
	}
}

func TestSendDispatch(t *testing.T) {
	a := newPong(t)
	pid := mustNew(t, a)
	if err := meshion.Send(pid, "hello"); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-a.got:
		if m != "hello" {
			t.Fatalf("got %v, want hello", m)
		}
	case <-time.After(time.Second):
		t.Fatal("Dispatch 未收到消息")
	}
}

func TestCallRet(t *testing.T) {
	a := newPong(t)
	pid := mustNew(t, a)
	val, err := meshion.Call(pid, "hi", 0)
	if err != nil || val != "pong:hi" {
		t.Fatalf("Call = (%v, %v), want (pong:hi, nil)", val, err)
	}
	_, err = meshion.Call(pid, "bad", 0)
	if err != errRejected {
		t.Fatalf("业务 errcode = %v, want rejected", err)
	}
}

func TestCallFrameworkError(t *testing.T) {
	a := newPong(t)
	pid := mustNew(t, a)

	if _, err := meshion.Call(meshion.Handle(9999), "x", 0); err != meshion.ErrNoService {
		t.Fatalf("Call(不存在) = %v, want ErrNoService", err)
	}
	// pong 只回 string：int 漏回 → 超时
	if _, err := meshion.Call(pid, 999, 50*time.Millisecond); err != meshion.ErrTimeout {
		t.Fatalf("漏回 = %v, want ErrTimeout", err)
	}
}

func TestKill(t *testing.T) {
	a := newPong(t)
	pid := mustNew(t, a)
	meshion.Kill(pid)
	meshion.Kill(pid)
	deadline := time.After(time.Second)
	for {
		if err := meshion.Send(pid, "x"); err == meshion.ErrNoService {
			break
		}
		select {
		case <-deadline:
			t.Fatal("Kill 后 Send 应返 ErrNoService")
		case <-time.After(10 * time.Millisecond):
		}
	}
	select {
	case <-a.released:
	case <-time.After(time.Second):
		t.Fatal("Kill 后 meshion.Release 未跑")
	}
}

func TestSignal(t *testing.T) {
	a := newPong(t)
	pid := mustNew(t, a)
	meshion.SendSignal(pid, meshion.SigExit)
	select {
	case m := <-a.got:
		if m != meshion.SigExit {
			t.Fatalf("got %v (%T), want SigExit", m, m)
		}
	case <-time.After(time.Second):
		t.Fatal("Signal 未同步直调 Dispatch")
	}
}

func TestAliasQuery(t *testing.T) {
	a := newPong(t)
	pid := mustNew(t, a)
	alias := fmt.Sprintf("echo-%d", time.Now().UnixNano()) // 全局别名表:count>1 防撞
	if err := meshion.Alias(pid, alias); err != nil {
		t.Fatal(err)
	}
	if q, ok := meshion.Query(alias); !ok || q != pid {
		t.Fatalf("Query = (%v, %v), want (%v, true)", q, ok, pid)
	}
	if err := meshion.Send(alias, "by-alias"); err != nil {
		t.Fatal(err)
	}
	if err := meshion.Send(pid, "by-handle"); err != nil {
		t.Fatal(err)
	}
}

func TestLoopSerial(t *testing.T) {
	a := newPong(t)
	pid := mustNew(t, a)
	const n = 100
	for i := 0; i < n; i++ {
		go meshion.Send(pid, i)
	}
	seen := make(map[any]bool)
	for i := 0; i < n; i++ {
		select {
		case m := <-a.got:
			if seen[m] {
				t.Fatalf("重复投递: %v", m)
			}
			seen[m] = true
		case <-time.After(2 * time.Second):
			t.Fatalf("只收到 %d/%d 条", len(seen), n)
		}
	}
}

func TestSendNeverBlocks(t *testing.T) {
	var count atomic.Int64
	slow := &slowPong{count: &count}
	pid := mustNew(t, slow)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 5000; i++ {
			if err := meshion.Send(pid, i); err != nil {
				t.Errorf("Send %d: %v", i, err)
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("慢消费反压了 Send——mq 应无界不阻塞")
	}
}

type slowPong struct {
	meshion.ActorBase
	count *atomic.Int64
}

func (a *slowPong) OnInit() error { return nil }
func (a *slowPong) OnMessage(msg *meshion.Message) {
	a.count.Add(1)
	time.Sleep(time.Millisecond)
}

func TestCallFlushOnKill(t *testing.T) {
	a := newPong(t)
	h := mustNew(t, a)
	go func() {
		time.Sleep(50 * time.Millisecond)
		meshion.Kill(h)
	}()
	// int 不回：在途，无限时等清算（死亡清算是唯一出口）
	if _, err := meshion.Call(h, 999, 0); err != meshion.ErrNoService {
		t.Fatalf("死亡清算代答 = %v, want ErrNoService", err)
	}
}

type srcEcho struct {
	meshion.ActorBase
	got chan meshion.Handle
}

func (a *srcEcho) OnInit() error { return nil }
func (a *srcEcho) OnMessage(msg *meshion.Message) {
	select {
	case a.got <- msg.Src:
	default:
	}
	msg.Ret(nil, nil)
}

func TestMessageSource(t *testing.T) {
	a := &srcEcho{got: make(chan meshion.Handle, 4)}
	h := mustNew(t, a)
	defer meshion.Kill(h)

	if err := meshion.Send(h, "x"); err != nil {
		t.Fatal(err)
	}
	if s := <-a.got; s != 0 {
		t.Fatalf("门面 Send: source = %d, want 0（匿名）", s)
	}
	if err := a.Send(h, "x"); err != nil {
		t.Fatal(err)
	}
	if s := <-a.got; s != h {
		t.Fatalf("ActorBase.Send: source = %d, want %d（实名）", s, h)
	}
	if _, err := a.Call(h, "x", 0); err != nil {
		t.Fatal(err)
	}
	if s := <-a.got; s != h {
		t.Fatalf("ActorBase.Call: source = %d, want %d（实名）", s, h)
	}

	var zero struct {
		meshion.ActorBase
	}
	if err := zero.Send(h, "x"); err != nil {
		t.Fatal(err)
	}
	if s := <-a.got; s != 0 {
		t.Fatalf("零值 ActorBase: source = %d, want 0", s)
	}
}

type panicky struct {
	meshion.ActorBase
}

func (a *panicky) OnInit() error              { return nil }
func (a *panicky) OnMessage(*meshion.Message) { panic("dispatch boom") }

// Dispatch panic：框架 recover 不崩进程，call 型代答 ErrCallFailed——
// 50ms 超时在上，代答失效则拿到 ErrTimeout，可判别。panic 后 loop 还活着。
func TestCallPanicReply(t *testing.T) {
	h := mustNew(t, &panicky{})
	defer meshion.Kill(h)
	if _, err := meshion.Call(h, "x", 0); err != meshion.ErrCallFailed {
		t.Fatalf("panic 代答 = %v, want ErrCallFailed", err)
	}
	if err := meshion.Send(h, "x"); err != nil {
		t.Fatal(err)
	}
}
