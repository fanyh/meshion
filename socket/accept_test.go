package socket

import (
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// 监听被外部关掉（不走 Close）：须报 Error 再收摊。
func TestAcceptLoopReportsListenerFailure(t *testing.T) {
	p, owner := newProbe(t)
	lid, err := Listen(Config{Addr: "127.0.0.1:0"}, I2Framer, owner)
	if err != nil {
		t.Fatal(err)
	}
	s := lookup(lid)
	if err := s.ln.Close(); err != nil {
		t.Fatal(err)
	}
	ev, ok := probeEvent(t, p).(Error)
	if !ok || ev.ID != lid {
		t.Fatalf("listener failure event = %#v", ev)
	}
	waitFinished(t, s)
}

func TestAcceptLoopClosesConnArrivingDuringClose(t *testing.T) {
	_, owner := newProbe(t)
	lid, err := Listen(Config{Addr: "127.0.0.1:0"}, I2Framer, owner)
	if err != nil {
		t.Fatal(err)
	}
	s := lookup(lid)
	s.closing.Store(true)
	nc, err := net.Dial("tcp", s.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	waitFinished(t, s)
	_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := nc.Read(make([]byte, 1)); err == nil {
		t.Fatal("conn accepted during close stayed open")
	}
}

func TestAcceptLoopDropsInboundBeyondLimit(t *testing.T) {
	p, owner := newProbe(t)
	oldLimit := socketMax.Load()
	defer socketMax.Store(oldLimit)
	baseline := socketCount.Load()
	if err := SetMaxSockets(int64(baseline) + 1); err != nil {
		t.Fatal(err)
	}
	lid, err := Listen(Config{Addr: "127.0.0.1:0"}, I2Framer, owner)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { Close(lid) })
	addr := lookup(lid).ln.Addr().String()

	rejected, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer rejected.Close()
	_ = rejected.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := rejected.Read(make([]byte, 1)); err == nil {
		t.Fatal("conn beyond global limit stayed open")
	}

	if err := SetMaxSockets(int64(baseline) + 2); err != nil {
		t.Fatal(err)
	}
	accepted, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer accepted.Close()
	if ev, ok := probeEvent(t, p).(Open); !ok {
		t.Fatalf("listener stopped after limit rejection: %#v", ev)
	}
}

func TestAcceptLoopRetriesTemporaryErrors(t *testing.T) {
	if !reserveSocket() {
		t.Fatal("reserve socket failed")
	}
	ln := &flakyListener{fail: 3, release: make(chan struct{})}
	s := &sock{id: ConnID(nextID.Add(1)), ln: ln, done: make(chan struct{})}
	go s.acceptLoop()

	deadline := time.Now().Add(2 * time.Second)
	for ln.calls.Load() < 4 {
		if time.Now().After(deadline) {
			t.Fatalf("accept 未重试: calls=%d", ln.calls.Load())
		}
		time.Sleep(time.Millisecond)
	}
	if s.closed() {
		t.Fatal("临时错误不应收摊")
	}
	s.finish()
	waitFinished(t, s)
}

func TestTemporaryAcceptError(t *testing.T) {
	errno := func(e error) error { return &net.OpError{Op: "accept", Err: os.NewSyscallError("accept", e)} }
	for _, err := range []error{errno(syscall.EMFILE), errno(syscall.ENFILE), errno(syscall.ENOBUFS), errno(syscall.ENOMEM)} {
		if !temporaryAcceptError(err) {
			t.Fatalf("%v 应为临时错误", err)
		}
	}
	if temporaryAcceptError(net.ErrClosed) {
		t.Fatal("listener 已关不是临时错误")
	}
}

func TestNextAcceptBackoff(t *testing.T) {
	var d time.Duration
	for _, want := range []time.Duration{
		5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond,
		40 * time.Millisecond, 80 * time.Millisecond, 160 * time.Millisecond,
		320 * time.Millisecond, 640 * time.Millisecond, time.Second, time.Second,
	} {
		if d = nextAcceptBackoff(d); d != want {
			t.Fatalf("backoff = %v, want %v", d, want)
		}
	}
}

type flakyListener struct {
	calls   atomic.Int32
	fail    int32
	release chan struct{}
	once    sync.Once
}

func (l *flakyListener) Accept() (net.Conn, error) {
	if n := l.calls.Add(1); n <= l.fail {
		return nil, &net.OpError{Op: "accept", Err: os.NewSyscallError("accept", syscall.EMFILE)}
	}
	<-l.release
	return nil, net.ErrClosed
}

func (l *flakyListener) Close() error {
	l.once.Do(func() { close(l.release) })
	return nil
}

func (l *flakyListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }
