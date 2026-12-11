package cluster

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

type limitedGobProtocol struct{ Protocol }

func (limitedGobProtocol) ListenFramer() socket.Framer  { return limitedI4{} }
func (limitedGobProtocol) ConnectFramer() socket.Framer { return limitedI4{} }

type limitedI4 struct{}

func (limitedI4) ReadFrame(r *bufio.Reader) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(header[:])
	if n > 1024 {
		return nil, socket.ErrTooLarge
	}
	b := make([]byte, int(n))
	_, err := io.ReadFull(r, b)
	return b, err
}
func (limitedI4) WriteFrame(b []byte) (net.Buffers, error) {
	if len(b) > 1024 {
		return nil, socket.ErrTooLarge
	}
	return socket.I4Framer.WriteFrame(b)
}

func TestCustomProtocol(t *testing.T) {
	custom := limitedGobProtocol{Protocol: GobProtocol}
	if _, err := custom.ConnectFramer().WriteFrame(make([]byte, 1025)); err != socket.ErrTooLarge {
		t.Fatal("custom write limit was not respected")
	}
	if _, err := custom.ListenFramer().ReadFrame(bufio.NewReader(bytes.NewReader([]byte{0, 0, 4, 1}))); err != socket.ErrTooLarge {
		t.Fatal("custom read limit was not respected")
	}
}

func TestStartUsesExplicitProtocol(t *testing.T) {
	// 前序测试（cluster_test 的 Loopback）已 Start：先谢幕再测；生产「成功后一次性」语义不变。
	if h, ok := meshion.Query(clusterdAlias); ok {
		done := meshion.Done(h)
		meshion.Kill(h)
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("previous clusterd did not release")
		}
	}
	startState.Store(0)
	for _, protocol := range []Protocol{limitedGobProtocol{Protocol: GobProtocol}, nil} {
		cfg := map[string]any{"cluster_listen": protocolAddress(t)}
		if err := Start(cfg, protocol); err != nil {
			t.Fatal(err)
		}
		if err := Start(cfg, protocol); !errors.Is(err, ErrAlreadyStarted) {
			t.Fatalf("successful Start must be once, got %v", err)
		}
		h, ok := meshion.Query(clusterdAlias)
		if !ok {
			t.Fatal("clusterd not started")
		}
		protocolKill(t, h)
		startState.Store(0)
	}
}

func TestSessionWrapSkipsPending(t *testing.T) {
	s := &sender{nextSess: 0x7fffffff, pending: map[uint32]*meshion.Message{1: nil}}
	if session := s.nextSession(); session != 2 {
		t.Fatalf("session=%d, want 2", session)
	}
}

func protocolAddress(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func protocolKill(t *testing.T, h meshion.Handle) {
	t.Helper()
	done := meshion.Done(h)
	meshion.Kill(h)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Errorf("protocol test actor %d did not release", h)
	}
}

func TestGobModeDoesNotFragment(t *testing.T) {
	b, err := GobProtocol.EncodeResponse(Response{Session: 3, Val: strings.Repeat("x", 70000)})
	if err != nil {
		t.Fatal(err)
	}
	bufs, err := GobProtocol.ListenFramer().WriteFrame(b)
	if err != nil || len(bufs) != 2 || !bytes.Equal(bufs[1], b) {
		t.Fatal("Gob mode must preserve single I4 frame")
	}
}

func TestRequestFramerErrorIsPreserved(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	s := &sender{addr: ln.Addr().String(), cfg: config{protocol: limitedGobProtocol{Protocol: GobProtocol}}}
	h, err := meshion.New(s)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { protocolKill(t, h) })
	_, err = meshion.Call(h, routing{target: "echo", msg: strings.Repeat("x", 2048)}, 3*time.Second)
	if !errors.Is(err, socket.ErrTooLarge) {
		t.Fatalf("framer error = %v, want ErrTooLarge", err)
	}
}

type largeProtocolReply struct {
	meshion.ActorBase
	reached chan struct{}
}

func (*largeProtocolReply) OnInit() error { return nil }
func (a *largeProtocolReply) OnMessage(m *meshion.Message) {
	close(a.reached)
	m.Ret(strings.Repeat("x", 2048), nil)
}

func TestResponseFramerErrorClosesConnection(t *testing.T) {
	server := &largeProtocolReply{reached: make(chan struct{})}
	eh, err := meshion.New(server)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { protocolKill(t, eh) })
	addr := protocolAddress(t)
	c := &clusterd{cfg: config{listen: addr, protocol: limitedGobProtocol{Protocol: GobProtocol}}, addrs: Address{"limited-reply": addr}}
	ch, err := meshion.New(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { protocolKill(t, ch) })
	sh, err := c.sender("limited-reply")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { protocolKill(t, sh) })
	_, err = meshion.Call(sh, routing{target: eh, msg: "small"}, 3*time.Second)
	if !errors.Is(err, meshion.ErrNoService) {
		t.Fatalf("failed response should close the connection and settle Call, got %v", err)
	}
	select {
	case <-server.reached:
	default:
		t.Fatal("request never reached the business handler")
	}
}
