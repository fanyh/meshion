package cluster

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

func newClusterdForSocket(t *testing.T) *clusterd {
	t.Helper()
	c := &clusterd{cfg: config{protocol: GobProtocol}}
	h, err := meshion.New(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { protocolKill(t, h) })
	return c
}

type socketSink struct{ meshion.ActorBase }

func (*socketSink) OnInit() error { return nil }

func newSocketSink(t *testing.T) meshion.Handle {
	t.Helper()
	h, err := meshion.New(&socketSink{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { protocolKill(t, h) })
	return h
}

func TestClusterdOnSocketUnknownConnIsIgnored(t *testing.T) {
	c := newClusterdForSocket(t)
	c.OnSocket(&meshion.Message{Msg: socket.Data{ID: 77, Data: []byte("x")}})
	c.OnSocket(&meshion.Message{Msg: socket.Closed{ID: 77}})
	c.OnSocket(&meshion.Message{Msg: socket.Error{ID: 77, Err: errors.New("listen down")}})
}

// agent 已死但 Closed 还没到：连接随 agent 一起关掉，表由 Closed 事件清。
func TestClusterdOnSocketClosesConnWhoseAgentIsGone(t *testing.T) {
	c := newClusterdForSocket(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	cid, err := socket.Connect(socket.Config{Addr: ln.Addr().String()}, GobProtocol.ConnectFramer(), newSocketSink(t))
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close(cid)
	peer, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()

	c.agents[cid] = meshion.Handle(0x7fffffff)
	c.OnSocket(&meshion.Message{Msg: socket.Data{ID: cid, Data: []byte("x")}})

	_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := peer.Read(make([]byte, 1)); err == nil {
		t.Fatal("conn outlived its agent")
	}
}

func TestClusterdOpenRegistersAgentAndReleaseKillsIt(t *testing.T) {
	c := newClusterdForSocket(t)
	c.OnSocket(&meshion.Message{Msg: socket.Open{ID: 9001}})
	h, ok := c.agents[9001]
	if !ok {
		t.Fatal("agent not registered on Open")
	}
	done := meshion.Done(h)
	if err := c.OnRelease(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("agent survived clusterd release")
	}
}
