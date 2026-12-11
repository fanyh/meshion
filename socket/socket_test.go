package socket_test

import (
	"bufio"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

type collector struct {
	meshion.ActorBase
	events chan any
	h      meshion.Handle
}

func (c *collector) OnInit() error { return nil }

func (c *collector) OnSocket(m *meshion.Message) {
	if v, ok := m.Msg.(socket.Closed); ok {
		socket.Close(v.ID)
	}
	c.events <- m.Msg
}

func TestMain(m *testing.M) {
	meshion.Start(nil, nil)
	go func() { os.Exit(m.Run()) }()
	meshion.Run()
}

func newCollector(t *testing.T) *collector {
	t.Helper()
	c := &collector{events: make(chan any, 64)}
	h, err := meshion.New(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { meshion.Kill(h) })
	c.h = h
	return c
}

type harness struct {
	lid  socket.ConnID
	addr string
	srv  *collector
	cli  *collector
}

func start(t *testing.T, cfg socket.Config, framer socket.Framer) *harness {
	t.Helper()
	h := &harness{srv: newCollector(t), cli: newCollector(t)}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h.addr = ln.Addr().String()
	ln.Close()
	cfg.Addr = h.addr
	h.lid, err = socket.Listen(cfg, framer, h.srv.h)
	if err != nil {
		t.Fatalf("socket.Listen: %v", err)
	}
	t.Cleanup(func() { socket.Close(h.lid) })
	return h
}

func (h *harness) connect(t *testing.T, cfg socket.Config, framer socket.Framer) socket.ConnID {
	t.Helper()
	cfg.Addr = h.addr
	id, err := socket.Connect(cfg, framer, h.cli.h)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { socket.Close(id) })
	return id
}

func waitEvent[T any](t *testing.T, c *collector) T {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case ev := <-c.events:
			if v, ok := ev.(T); ok {
				return v
			}
		case <-deadline:
			t.Fatalf("等不到事件 %T", *new(T))
			return *new(T)
		}
	}
}

func TestRoundTrip(t *testing.T) {
	for _, framer := range []socket.Framer{socket.I2Framer, socket.I4Framer} {
		h := start(t, socket.Config{}, framer)
		c := h.connect(t, socket.Config{}, framer)

		open := waitEvent[socket.Open](t, h.srv)
		if err := socket.Write(open.ID, []byte("hi")); err != nil {
			t.Fatalf("socket.Write(accept): %v", err)
		}
		cliOpen := waitEvent[socket.Open](t, h.cli)
		if cliOpen.ID != c {
			t.Fatalf("Open.ID = %d, want %d", cliOpen.ID, c)
		}
		if d := waitEvent[socket.Data](t, h.cli); string(d.Data) != "hi" {
			t.Fatalf("客户端帧 = %q", d.Data)
		}
		for _, s := range []string{"a", "", "hello frame", string(make([]byte, 5000))} {
			if err := socket.Write(c, []byte(s)); err != nil {
				t.Fatalf("%T socket.Write(connect): %v", framer, err)
			}
			if d := waitEvent[socket.Data](t, h.srv); string(d.Data) != s {
				t.Fatalf("%T 帧 = %q, want %q", framer, d.Data, s)
			}
		}
	}
}

func TestConfigCheck(t *testing.T) {
	wd := newCollector(t)
	if _, err := socket.Listen(socket.Config{}, socket.I2Framer, wd.h); !errors.Is(err, socket.ErrNoAddr) {
		t.Fatalf("缺 Addr = %v, want ErrNoAddr", err)
	}
	if _, err := socket.Listen(socket.Config{Addr: ":0"}, nil, wd.h); !errors.Is(err, socket.ErrNoFramer) {
		t.Fatalf("缺 framer = %v, want ErrNoFramer", err)
	}
	if _, err := socket.Connect(socket.Config{Addr: "127.0.0.1:1"}, nil, wd.h); !errors.Is(err, socket.ErrNoFramer) {
		t.Fatalf("Connect 缺 framer = %v, want ErrNoFramer", err)
	}
}

// I2 上限 65535，I4 下 70000 合法。
func TestFrameLimit(t *testing.T) {
	h := start(t, socket.Config{}, socket.I2Framer)
	c := h.connect(t, socket.Config{}, socket.I2Framer)
	if err := socket.Write(c, make([]byte, 70000)); !errors.Is(err, socket.ErrTooLarge) {
		t.Fatalf("I2 写 70000 = %v, want ErrTooLarge", err)
	}
	if err := socket.Write(c, make([]byte, 65535)); err != nil {
		t.Fatalf("I2 写 65535 = %v, want nil", err)
	}

	h4 := start(t, socket.Config{}, socket.I4Framer)
	c4 := h4.connect(t, socket.Config{}, socket.I4Framer)
	if err := socket.Write(c4, make([]byte, 70000)); err != nil {
		t.Fatalf("I4 写 70000 = %v, want nil", err)
	}
	if d := waitEvent[socket.Data](t, h4.srv); len(d.Data) != 70000 {
		t.Fatalf("I4 帧 = %d 字节, want 70000", len(d.Data))
	}
}

func TestLineFramer(t *testing.T) {
	h := start(t, socket.Config{}, socket.LineFramer)
	c := h.connect(t, socket.Config{}, socket.LineFramer)

	if err := socket.Write(c, []byte("hi")); err != nil {
		t.Fatal(err)
	}
	if d := waitEvent[socket.Data](t, h.srv); string(d.Data) != "hi\n" {
		t.Fatalf("行帧 = %q, want %q", d.Data, "hi\n")
	}

	nc, err := net.Dial("tcp", h.addr) // 一次灌两行（粘包）
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	waitEvent[socket.Open](t, h.srv)
	if _, err := nc.Write([]byte("a\nb\n")); err != nil {
		t.Fatal(err)
	}
	if d := waitEvent[socket.Data](t, h.srv); string(d.Data) != "a\n" {
		t.Fatalf("行 1 = %q", d.Data)
	}
	if d := waitEvent[socket.Data](t, h.srv); string(d.Data) != "b\n" {
		t.Fatalf("行 2 = %q", d.Data)
	}

	if err := socket.Write(c, []byte("x\ny")); !errors.Is(err, socket.ErrTooLarge) {
		t.Fatalf("行含分隔符 = %v, want ErrTooLarge", err)
	}
}

func TestFrameGarble(t *testing.T) {
	h := start(t, socket.Config{}, socket.I4Framer)
	nc, err := net.Dial("tcp", h.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	waitEvent[socket.Open](t, h.srv)

	if _, err := nc.Write([]byte{0, 0, 0, 4, 'x'}); err != nil { // 声明 4 发 1
		t.Fatal(err)
	}
	_ = nc.Close()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case ev := <-h.srv.events:
			if _, bad := ev.(socket.Error); bad {
				t.Fatal("连接死不该报 Error（与 Closed 互斥）")
			}
			if _, ok := ev.(socket.Closed); ok {
				return
			}
		case <-deadline:
			t.Fatal("残帧后等不到 Closed")
		}
	}
}

func TestWriteRejectsListener(t *testing.T) {
	h := start(t, socket.Config{}, socket.I2Framer)
	if err := socket.Write(h.lid, []byte("x")); !errors.Is(err, socket.ErrNoConn) {
		t.Fatalf("写监听 id = %v, want ErrNoConn", err)
	}
	if err := socket.Write(999999, []byte("x")); !errors.Is(err, socket.ErrNoConn) {
		t.Fatalf("写查无 id = %v, want ErrNoConn", err)
	}
}

func TestCloseExactlyOnce(t *testing.T) {
	h := start(t, socket.Config{}, socket.I2Framer)
	c := h.connect(t, socket.Config{}, socket.I2Framer)

	open := waitEvent[socket.Open](t, h.srv)
	socket.Close(c)
	waitEvent[socket.Closed](t, h.cli)
	waitEvent[socket.Closed](t, h.srv)
	select {
	case ev := <-h.srv.events:
		t.Fatalf("Close 后又来事件 %T", ev)
	default:
	}
	if err := socket.Write(open.ID, []byte("late")); !errors.Is(err, socket.ErrNoConn) {
		t.Fatalf("断后 Write = %v, want ErrNoConn", err)
	}

	c2 := h.connect(t, socket.Config{}, socket.I2Framer)
	open2 := waitEvent[socket.Open](t, h.srv)
	socket.Close(open2.ID)
	waitEvent[socket.Closed](t, h.cli)
	waitEvent[socket.Closed](t, h.srv)
	socket.Close(open2.ID) // 幂等
	_ = c2
}

// Close(listen id) 只关监听，不级联已 accept 的连接。
func TestCloseListenerIndependentOfConns(t *testing.T) {
	h := start(t, socket.Config{}, socket.I2Framer)
	c1 := h.connect(t, socket.Config{}, socket.I2Framer)
	h.connect(t, socket.Config{}, socket.I2Framer)
	waitEvent[socket.Open](t, h.srv)
	waitEvent[socket.Open](t, h.srv)
	waitEvent[socket.Open](t, h.cli) // 排空在途事件，避免残留被误当级联
	waitEvent[socket.Open](t, h.cli)

	socket.Close(h.lid)
	for _, c := range []*collector{h.srv, h.cli} {
		select {
		case ev := <-c.events:
			t.Fatalf("关监听不该级联断连接（%T）", ev)
		default:
		}
	}
	if err := socket.Write(c1, []byte("still alive")); err != nil {
		t.Fatalf("关监听后连接写 = %v", err)
	}
	if d := waitEvent[socket.Data](t, h.srv); string(d.Data) != "still alive" {
		t.Fatalf("帧 = %q", d.Data)
	}
	socket.Close(h.lid) // 幂等
}

func TestBacklogDoesNotRejectWrites(t *testing.T) {
	h := start(t, socket.Config{}, socket.I2Framer)
	nc, err := net.Dial("tcp", h.addr) // 无人读
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	id := waitEvent[socket.Open](t, h.srv).ID

	big := make([]byte, 8000)
	for i := 0; i < 3000; i++ {
		if err := socket.Write(id, big); err != nil {
			t.Fatalf("正常连接不能因待发积压拒收: %v", err)
		}
	}
	select {
	case ev := <-h.srv.events:
		t.Fatalf("积压本身不该自动断连（%T）", ev)
	default:
	}
}

// framer panic：进程不崩，Closed 恰一次、连接出表。
func TestFramerPanicKillsConn(t *testing.T) {
	h := start(t, socket.Config{}, &bombFramer{Framer: socket.I2Framer, bombRead: 2})
	c := h.connect(t, socket.Config{}, socket.I2Framer)

	if err := socket.Write(c, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := socket.Write(c, []byte("two")); err != nil {
		t.Fatal(err)
	}
	if d := waitEvent[socket.Data](t, h.srv); string(d.Data) != "one" {
		t.Fatalf("panic 前的帧 = %q", d.Data)
	}
	waitEvent[socket.Closed](t, h.srv)
	waitEvent[socket.Closed](t, h.cli)
	select {
	case ev := <-h.srv.events:
		t.Fatalf("kill 后又来事件 %T", ev)
	default:
	}
}

// bombFramer 读到第 n 帧 panic（1 起，0 = 不炸）。
type bombFramer struct {
	socket.Framer
	bombRead int
	r        int
}

func (b *bombFramer) ReadFrame(rd *bufio.Reader) ([]byte, error) {
	b.r++
	if b.r == b.bombRead {
		panic("boom")
	}
	return b.Framer.ReadFrame(rd)
}

func TestWriteTimeout(t *testing.T) {
	h := start(t, socket.Config{Timeout: 50 * time.Millisecond}, socket.I2Framer)
	nc, err := net.Dial("tcp", h.addr) // 无人读
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	id := waitEvent[socket.Open](t, h.srv).ID

	big := make([]byte, 8000)
	for i := 0; i < 5000; i++ {
		if err := socket.Write(id, big); err != nil {
			break
		}
	}
	waitEvent[socket.Closed](t, h.srv)
}

// 连上即写：Open 先行、帧随后，同一收件人保序。
func TestAcceptDeliversToCreator(t *testing.T) {
	h := start(t, socket.Config{}, socket.LineFramer)
	nc, err := net.Dial("tcp", h.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	if _, err := nc.Write([]byte("one\ntwo\n")); err != nil {
		t.Fatal(err)
	}
	var id socket.ConnID
	for i, want := range []any{socket.Open{}, "one\n", "two\n"} {
		select {
		case ev := <-h.srv.events:
			switch v := ev.(type) {
			case socket.Open:
				if i != 0 {
					t.Fatalf("Open 应在帧之前,却是第 %d 个事件", i)
				}
				id = v.ID
			case socket.Data:
				if v.ID != id || string(v.Data) != want {
					t.Fatalf("帧 = conn=%d %q, want conn=%d %q", v.ID, v.Data, id, want)
				}
			default:
				t.Fatalf("意外事件 %T", ev)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("等不到第 %d 个事件", i)
		}
	}
}

func TestCreatorGoneClosesConn(t *testing.T) {
	srv := &collector{events: make(chan any, 64)}
	sh, err := meshion.New(srv)
	if err != nil {
		t.Fatal(err)
	}
	srv.h = sh
	addr := freeAddr(t)
	lid, err := socket.Listen(socket.Config{Addr: addr}, socket.LineFramer, sh)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { socket.Close(lid) })

	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	id := waitEvent[socket.Open](t, srv).ID
	meshion.Kill(sh)
	select {
	case <-meshion.Done(sh):
	case <-time.After(3 * time.Second):
		t.Fatal("actor 未释放")
	}
	_ = nc.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := nc.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("创建者已死，静默连接应被断开: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second) // 对端见断时收口可能未走完
	for !errors.Is(socket.Write(id, nil), socket.ErrNoConn) {
		if time.Now().After(deadline) {
			t.Fatal("断后 slot 应已注销(Write 应返 ErrNoConn)")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}
