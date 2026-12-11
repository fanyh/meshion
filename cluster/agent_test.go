package cluster

import (
	"bufio"
	"encoding/gob"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

func init() {
	// Gob 线上没有 NameQuery 的生产用法；测试用同一条 decode 路径验证 agent 的控制请求分派。
	gob.Register(NameQuery(""))
}

type agentPeer struct {
	frames chan *Response
	done   chan struct{}
}

func newAgentPeer(t *testing.T) (string, *agentPeer) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &agentPeer{frames: make(chan *Response, 4), done: make(chan struct{})}
	go func() {
		defer close(p.done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		reader, decode := bufio.NewReader(conn), GobProtocol.NewResponseDecoder()
		for {
			frame, err := socket.I4Framer.ReadFrame(reader)
			if err != nil {
				return
			}
			resp, err := decode(frame)
			if err != nil {
				return
			}
			if resp != nil {
				p.frames <- resp
			}
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		select {
		case <-p.done:
		case <-time.After(3 * time.Second):
			t.Error("agent peer did not stop")
		}
	})
	return ln.Addr().String(), p
}

func (p *agentPeer) response(t *testing.T) *Response {
	t.Helper()
	select {
	case resp := <-p.frames:
		return resp
	case <-time.After(2 * time.Second):
		t.Fatal("no response from agent")
		return nil
	}
}

func newTestAgent(t *testing.T, addr string) (*agent, meshion.Handle) {
	t.Helper()
	sink := &batchLocalEcho{}
	h, err := meshion.New(sink)
	if err != nil {
		t.Fatal(err)
	}
	if err := meshion.Alias(h, "agent-test-echo"); err != nil {
		t.Fatal(err)
	}
	cid, err := socket.Connect(socket.Config{Addr: addr}, socket.I4Framer, h)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		socket.Close(cid)
		protocolKill(t, h)
	})
	a := &agent{conn: cid, protocol: GobProtocol}
	if err := a.OnInit(); err != nil {
		t.Fatal(err)
	}
	return a, h
}

func (a *agent) sendForTest(t *testing.T, r request) {
	t.Helper()
	b, err := GobProtocol.EncodeRequest(r)
	if err != nil {
		t.Fatal(err)
	}
	a.onData(b)
}

func TestAgentControlRequests(t *testing.T) {
	addr, peer := newAgentPeer(t)
	a, h := newTestAgent(t, addr)

	a.sendForTest(t, request{Target: NameQuery("agent-test-echo"), Session: 11})
	if resp := peer.response(t); resp.Session != 11 || resp.Err != nil || resp.Val != int64(h) {
		t.Fatalf("name query hit: %+v", resp)
	}

	a.sendForTest(t, request{Target: NameQuery("agent-test-missing"), Session: 12})
	if resp := peer.response(t); resp.Session != 12 || !errors.Is(resp.Err, meshion.ErrNoService) {
		t.Fatalf("name query miss: %+v", resp)
	}
}

func TestAgentPushToMissingTargetKeepsConnection(t *testing.T) {
	addr, peer := newAgentPeer(t)
	a, _ := newTestAgent(t, addr)

	a.sendForTest(t, request{Target: meshion.Handle(9_000_000), Msg: "nowhere", Push: true, Session: 13})
	a.sendForTest(t, request{Target: NameQuery("agent-test-echo"), Session: 14})
	if resp := peer.response(t); resp.Session != 14 || resp.Err != nil {
		t.Fatalf("connection unusable after failed push: %+v", resp)
	}
}

func TestAgentMalformedFrameClosesConnection(t *testing.T) {
	addr, peer := newAgentPeer(t)
	a, _ := newTestAgent(t, addr)

	a.onData([]byte{0xff})
	select {
	case <-peer.done:
	case <-time.After(3 * time.Second):
		t.Fatal("malformed frame did not close the connection")
	}
}

func TestAgentReplyFallsBackToErrorResponse(t *testing.T) {
	addr, peer := newAgentPeer(t)
	a, _ := newTestAgent(t, addr)

	a.reply(21, make(chan int), nil)
	if resp := peer.response(t); resp.Session != 21 || resp.Err == nil {
		t.Fatalf("unencodable value was not replaced by an error response: %+v", resp)
	}
}
