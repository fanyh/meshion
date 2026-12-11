package gate_test

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/fanyh/meshion/gate"
	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

type client struct {
	nc net.Conn
	r  *bufio.Reader
}

func (c *client) write(s string) error {
	var hdr [2]byte
	binary.BigEndian.PutUint16(hdr[:], uint16(len(s)))
	_, err := c.nc.Write(append(hdr[:], s...))
	return err
}

func (c *client) read() (string, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return "", err
	}
	b := make([]byte, binary.BigEndian.Uint16(hdr[:]))
	if _, err := io.ReadFull(c.r, b); err != nil {
		return "", err
	}
	return string(b), nil
}

type owner struct {
	meshion.ActorBase
	packets chan gate.Packet
	closed  chan gate.ConnID
}

func (o *owner) OnInit() error { return nil }

func (o *owner) OnMessage(msg *meshion.Message) {
	switch v := msg.Msg.(type) {
	case gate.Packet:
		o.packets <- v
	case gate.Closed:
		o.closed <- v.Conn
	}
}

func TestMain(m *testing.M) {
	meshion.Start(nil, nil)
	go func() { os.Exit(m.Run()) }()
	meshion.Run()
}

func newOwner(t *testing.T) (*owner, meshion.Handle) {
	t.Helper()
	o := &owner{packets: make(chan gate.Packet, 8), closed: make(chan gate.ConnID, 4)}
	h, err := meshion.New(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { meshion.Kill(h) })
	return o, h
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	return &client{nc: nc, r: bufio.NewReader(nc)}
}

func startGate(t *testing.T, cfg gate.Config, watchdog meshion.Handle) (meshion.Handle, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	cfg.Listen = addr
	h, err := meshion.New(&gate.Gate{Cfg: cfg, Watchdog: watchdog})
	if err != nil {
		t.Fatalf("New(Gate): %v", err)
	}
	t.Cleanup(func() { meshion.Kill(h) })
	return h, addr
}

func recvPacket(t *testing.T, o *owner) gate.Packet {
	t.Helper()
	select {
	case p := <-o.packets:
		return p
	case <-time.After(3 * time.Second):
		t.Fatal("等不到 Packet")
		return gate.Packet{}
	}
}

func TestPacketRoundTrip(t *testing.T) {
	hall, hallH := newOwner(t)
	g, addr := startGate(t, gate.Config{}, hallH)
	client := dial(t, addr)

	if err := client.write("hello"); err != nil {
		t.Fatal(err)
	}
	p := recvPacket(t, hall)
	if string(p.Data) != "hello" {
		t.Fatalf("Packet.Data = %q, want hello", p.Data)
	}

	if err := socket.Write(p.Conn, []byte("welcome")); err != nil {
		t.Fatalf("socket.Write: %v", err)
	}
	got, err := client.read()
	if err != nil || got != "welcome" {
		t.Fatalf("回写 = (%q, %v)", got, err)
	}

	if err := meshion.Send(g, gate.Kick{Conn: p.Conn}); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-hall.closed:
		if id != p.Conn {
			t.Fatalf("Closed.Conn = %d, want %d", id, p.Conn)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("等不到 Closed 事件")
	}
	if err := socket.Write(p.Conn, []byte("late")); err == nil {
		t.Fatal("断连后回写应失败")
	}
}

func TestBindHandover(t *testing.T) {
	hall, hallH := newOwner(t)
	role, roleH := newOwner(t)
	g, addr := startGate(t, gate.Config{}, hallH)
	client := dial(t, addr)

	if err := client.write("login"); err != nil {
		t.Fatal(err)
	}
	p := recvPacket(t, hall)

	if _, err := hall.Call(g, gate.Bind{Conn: p.Conn, Target: roleH}, 3*time.Second); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if err := client.write("play"); err != nil {
		t.Fatal(err)
	}
	if got := recvPacket(t, role); string(got.Data) != "play" {
		t.Fatalf("换绑后 Packet = %q", got.Data)
	}
	select {
	case p := <-hall.packets:
		t.Fatalf("换绑后旧 owner 还收到 %q", p.Data)
	default:
	}
	if _, err := hall.Call(g, gate.Bind{Conn: 999999, Target: roleH}, 3*time.Second); !errors.Is(err, meshion.ErrNoService) {
		t.Fatalf("不在册的连接 Bind = %v, want ErrNoService", err)
	}
}

func TestMaxConns(t *testing.T) {
	hall, hallH := newOwner(t)
	_, addr := startGate(t, gate.Config{MaxConns: 1}, hallH)

	first := dial(t, addr)
	if err := first.write("in"); err != nil {
		t.Fatal(err)
	}
	recvPacket(t, hall)

	second := dial(t, addr)
	if _, err := second.read(); err == nil {
		t.Fatal("超出 MaxConns 的新连应立即断开")
	}
}

// 慢客户端的积压不让 Write 拒收，也不阻塞 Gate 的串行域。
func TestWriteBacklogDoesNotReject(t *testing.T) {
	hall, hallH := newOwner(t)
	g, addr := startGate(t, gate.Config{}, hallH)

	client := dial(t, addr)
	if err := client.write("in"); err != nil {
		t.Fatal(err)
	}
	p := recvPacket(t, hall)

	big := make([]byte, 4000)
	for i := 0; i < 3000; i++ {
		if err := socket.Write(p.Conn, big); err != nil {
			t.Fatalf("积压不应拒收: %v", err)
		}
	}
	if _, err := hall.Call(g, gate.Bind{Conn: p.Conn, Target: hallH}, 3*time.Second); err != nil {
		t.Fatal("积压不该阻塞 Gate 或直接断连")
	}
}

func TestNewRejectsIncomplete(t *testing.T) {
	_, hallH := newOwner(t)
	if _, err := meshion.New(&gate.Gate{Watchdog: hallH}); err == nil {
		t.Fatal("缺 Cfg.Listen 应返错")
	}
	if _, err := meshion.New(&gate.Gate{Cfg: gate.Config{Listen: "127.0.0.1:0"}}); err == nil {
		t.Fatal("缺 Watchdog 应返错")
	}
}
