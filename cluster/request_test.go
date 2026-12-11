package cluster

import (
	"bufio"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

type inspectPending struct{}
type inspectedSender struct{ sender }

func (s *inspectedSender) OnMessage(m *meshion.Message) {
	if _, ok := m.Msg.(inspectPending); ok {
		m.Ret(len(s.pending), nil)
		return
	}
	s.sender.OnMessage(m)
}

type requestPeer struct {
	conn     net.Conn
	requests chan *Request
	accepted chan struct{}
	stop     chan struct{}
	done     chan struct{}
}

func newRequestPeer(t *testing.T) (string, *requestPeer) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &requestPeer{requests: make(chan *Request, 8), accepted: make(chan struct{}), stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(p.done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		p.conn = conn
		close(p.accepted)
		reader, decode := bufio.NewReader(conn), GobProtocol.NewRequestDecoder()
		for {
			frame, err := socket.I4Framer.ReadFrame(reader)
			if err != nil {
				return
			}
			r, err := decode(frame)
			if err != nil {
				return
			}
			select {
			case p.requests <- r:
			case <-p.stop:
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(p.stop)
		ln.Close()
		select {
		case <-p.accepted:
			p.conn.Close()
		case <-p.done:
		}
		<-p.done
	})
	return ln.Addr().String(), p
}

func (p *requestPeer) reply(t *testing.T, session uint32, val any) {
	t.Helper()
	<-p.accepted
	b, err := GobProtocol.EncodeResponse(Response{Session: session, Val: val})
	if err != nil {
		t.Fatal(err)
	}
	frames, err := socket.I4Framer.WriteFrame(b)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := frames.WriteTo(p.conn); err != nil {
		t.Fatal(err)
	}
}

func peerRequest(t *testing.T, p *requestPeer) *Request {
	t.Helper()
	select {
	case r := <-p.requests:
		return r
	case <-time.After(time.Second):
		t.Fatal("peer received no request")
		return nil
	}
}

type batchLocalEcho struct{ meshion.ActorBase }

func (*batchLocalEcho) OnInit() error                { return nil }
func (*batchLocalEcho) OnMessage(m *meshion.Message) { m.Ret(m.Msg, nil) }

// 超时不在本地清账：pending 留到迟到回包——回包销账（fulfill），调用方侧由内核墓碑收死信。
func TestTimedOutRequestRetainsPendingUntilReply(t *testing.T) {
	addr, peer := newRequestPeer(t)
	s := &inspectedSender{sender: sender{addr: addr, cfg: config{protocol: GobProtocol}}}
	h, err := meshion.New(s)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { protocolKill(t, h) })
	if _, err := meshion.Call(h, routing{target: "echo", msg: "slow"}, 100*time.Millisecond); !errors.Is(err, meshion.ErrTimeout) {
		t.Fatalf("timeout: %v", err)
	}
	first := peerRequest(t, peer)
	waitWirePending(t, h, 1)
	peer.reply(t, first.Session, "late")
	waitWirePending(t, h, 0)
	res := make(chan meshion.Result, 1)
	go func() {
		val, err := meshion.Call(h, routing{target: "echo", msg: "next"}, time.Second)
		res <- meshion.Result{Val: val, Err: err}
	}()
	second := peerRequest(t, peer)
	peer.reply(t, second.Session, "ok")
	select {
	case r := <-res:
		if r.Err != nil || r.Val != "ok" {
			t.Fatalf("late reply damaged connection: %+v", r)
		}
	case <-time.After(time.Second):
		t.Fatal("next request did not settle")
	}
}

func TestMalformedReplyDisconnects(t *testing.T) {
	addr, peer := newRequestPeer(t)
	s := &inspectedSender{sender: sender{addr: addr, cfg: config{protocol: GobProtocol}}}
	h, err := meshion.New(s)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { protocolKill(t, h) })
	done := make(chan error, 1)
	go func() {
		_, err := meshion.Call(h, routing{target: "echo", msg: "x"}, time.Second)
		done <- err
	}()
	peerRequest(t, peer)
	if _, err := peer.conn.Write([]byte{0, 0, 0, 1, 255}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, meshion.ErrNoService) {
		t.Fatalf("bad reply: %v", err)
	}
	waitWirePending(t, h, 0)
}

func waitWirePending(t *testing.T, h meshion.Handle, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		value, err := meshion.Call(h, inspectPending{}, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if value == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("wire pending=%v, want %d", value, want)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestStartFailureRetryAndNoImplicitRestart(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := Start(map[string]any{"cluster_listen": addr}, nil); err == nil {
		ln.Close()
		t.Fatal("occupied port accepted")
	}
	ln.Close()
	if err := Start(map[string]any{"cluster_listen": addr}, nil); err != nil {
		t.Fatal(err)
	}
	h, _ := meshion.Query(clusterdAlias)
	protocolKill(t, h)
	t.Cleanup(func() { startState.Store(0) })
	if err := Reload(Address{}); !errors.Is(err, meshion.ErrNoService) {
		t.Fatalf("Reload restarted: %v", err)
	}
	if err := Start(nil, nil); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("Start repeated: %v", err)
	}
}

// 不限时 RCall + 沉默对端：pending 活到断线（显式信任的唯一出口），断线立即清算。
func TestUnlimitedRCallSilentPeerRetainsPendingUntilDisconnect(t *testing.T) {
	addr, peer := newRequestPeer(t)
	s := &inspectedSender{sender: sender{addr: addr, cfg: config{protocol: GobProtocol}}}
	h, err := meshion.New(s)
	if err != nil {
		t.Fatal(err)
	}
	if err := meshion.Alias(h, senderPrefix+"request-unlimited"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { protocolKill(t, h) })
	caller := &batchLocalEcho{}
	callerH, err := meshion.New(caller)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { protocolKill(t, callerH) })
	meshion.EnableRemote(meshion.RemoteHook{Send: remoteSend, Call: remoteCall})
	done := make(chan error, 1)
	go func() { _, err := caller.RCall("request-unlimited", "echo", "silent", 0); done <- err }()
	peerRequest(t, peer)
	time.Sleep(30 * time.Millisecond)
	count, err := meshion.Call(h, inspectPending{}, time.Second)
	if err != nil || count != 1 {
		t.Fatalf("unlimited pending should stay alive: %v %v", count, err)
	}
	peer.conn.Close()
	select {
	case err := <-done:
		if !errors.Is(err, meshion.ErrNoService) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("disconnect did not release unlimited RCall")
	}
}
