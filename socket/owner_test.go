package socket

import (
	"bufio"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/fanyh/meshion/meshion"
)

func waitOwner(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("owner did not finish releasing")
	}
}

func waitFinished(t *testing.T, s *sock) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(3 * time.Second):
		t.Fatalf("socket %d was not reclaimed", s.id)
	}
	// done 在收尾开始时关闭，需等 Once 赢家完成。
	s.dead.Do(func() { t.Fatal("done closed without finish") })
	if lookup(s.id) != nil {
		t.Fatalf("socket %d still registered", s.id)
	}
}

func TestOwnerExitReclaimsSilentSockets(t *testing.T) {
	p, owner := newProbe(t)
	lid, err := Listen(Config{Addr: "127.0.0.1:0"}, I2Framer, owner)
	if err != nil {
		t.Fatal(err)
	}
	listener := lookup(lid)
	addr := listener.ln.Addr().String()
	var resources []*sock
	resources = append(resources, listener)
	var peers []net.Conn
	for i := 0; i < 2; i++ {
		nc, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		peers = append(peers, nc)
		t.Cleanup(func() { _ = nc.Close() })
		id := probeEvent(t, p).(Open).ID
		resources = append(resources, lookup(id))
	}
	rawListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer rawListener.Close()
	cid, err := Connect(Config{Addr: rawListener.Addr().String()}, I2Framer, owner)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := rawListener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	peers = append(peers, peer)
	if got := probeEvent(t, p).(Open); got.ID != cid {
		t.Fatalf("outbound Open = %+v", got)
	}
	resources = append(resources, lookup(cid))
	done := meshion.Done(owner)
	meshion.Kill(owner)
	waitOwner(t, done)
	for _, s := range resources {
		waitFinished(t, s)
	}
	for _, nc := range peers {
		_ = nc.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := nc.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
			t.Fatalf("silent peer should observe EOF: %v", err)
		}
	}
	if nc, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		_ = nc.Close()
		t.Fatal("owner's listener still accepts connections")
	}
}

type busySocketOwner struct {
	meshion.ActorBase
	entered chan struct{}
	gate    chan struct{}
}

func (a *busySocketOwner) OnInit() error { return nil }
func (a *busySocketOwner) OnMessage(*meshion.Message) {
	close(a.entered)
	<-a.gate
}

func TestOwnerExitWithOpenStillQueued(t *testing.T) {
	a := &busySocketOwner{entered: make(chan struct{}), gate: make(chan struct{})}
	owner, err := meshion.New(a)
	if err != nil {
		t.Fatal(err)
	}
	unblock := sync.OnceFunc(func() { close(a.gate) })
	t.Cleanup(func() { unblock(); meshion.Kill(owner) })
	if err := meshion.Send(owner, "block"); err != nil {
		t.Fatal(err)
	}
	waitOwner(t, a.entered)
	lid, err := Listen(Config{Addr: "127.0.0.1:0"}, I2Framer, owner)
	if err != nil {
		t.Fatal(err)
	}
	listener := lookup(lid)
	nc, err := net.Dial("tcp", listener.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	var accepted *sock
	deadline := time.Now().Add(3 * time.Second)
	for accepted == nil {
		// owner 被阻塞，Open 只能排队。
		for _, stat := range meshion.Stats() {
			if stat.Handle == owner && stat.MQLen > 0 {
				slots.Range(func(_, value any) bool {
					s := value.(*sock)
					if s.watchdog == owner && s.nc != nil {
						accepted = s
						return false
					}
					return true
				})
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("Open did not queue")
		}
		time.Sleep(time.Millisecond)
	}
	done := meshion.Done(owner)
	meshion.Kill(owner)
	unblock()
	waitOwner(t, done)
	waitFinished(t, listener)
	waitFinished(t, accepted)
}

type failingSocketOwner struct {
	meshion.ActorBase
	listener *sock
	panics   bool
}

func (a *failingSocketOwner) OnInit() error {
	lid, err := Listen(Config{Addr: "127.0.0.1:0"}, I2Framer, a.Self())
	if err != nil {
		return err
	}
	a.listener = lookup(lid)
	if a.panics {
		panic("init failure after listen")
	}
	return errors.New("init failure after listen")
}

func TestOwnerInitFailureReclaimsListener(t *testing.T) {
	for _, panics := range []bool{false, true} {
		a := &failingSocketOwner{panics: panics}
		if h, err := meshion.New(a); h != 0 || err == nil {
			t.Fatalf("failed New = (%d, %v)", h, err)
		}
		if a.listener == nil {
			t.Fatal("listener should have been created before init failure")
		}
		waitFinished(t, a.listener)
	}
}

func TestDeadOwnerRejectsSocketCreation(t *testing.T) {
	if _, err := Listen(Config{Addr: "127.0.0.1:0"}, I2Framer, 0); !errors.Is(err, ErrNoConn) {
		t.Fatalf("Listen for unknown owner = %v", err)
	}
	if _, err := Connect(Config{Addr: "127.0.0.1:0"}, I2Framer, 0); !errors.Is(err, ErrNoConn) {
		t.Fatalf("Connect must reject owner before Dial: %v", err)
	}
}

type interruptedConn struct {
	started chan struct{}
	closed  chan struct{}
	start   sync.Once
	stop    sync.Once
}

func (c *interruptedConn) Read([]byte) (int, error) {
	<-c.closed
	return 0, net.ErrClosed
}
func (c *interruptedConn) Write([]byte) (int, error) {
	c.start.Do(func() { close(c.started) })
	<-c.closed // 不实现写期限，验证只靠 Close 中断
	return 0, net.ErrClosed
}
func (c *interruptedConn) Close() error {
	c.stop.Do(func() { close(c.closed) })
	return nil
}
func (c *interruptedConn) LocalAddr() net.Addr              { return nil }
func (c *interruptedConn) RemoteAddr() net.Addr             { return nil }
func (c *interruptedConn) SetDeadline(time.Time) error      { return nil }
func (c *interruptedConn) SetReadDeadline(time.Time) error  { return nil }
func (c *interruptedConn) SetWriteDeadline(time.Time) error { return nil }

func TestOwnerExitInterruptsBlockedWrite(t *testing.T) {
	p, owner := newProbe(t)
	nc := &interruptedConn{started: make(chan struct{}), closed: make(chan struct{})}
	t.Cleanup(func() { _ = nc.Close() })
	if !reserveSocket() {
		t.Fatal("reservation failed")
	}
	id, err := newConn(nc, Config{Timeout: time.Hour}, I2Framer, owner, meshion.Done(owner))
	if err != nil {
		t.Fatal(err)
	}
	_ = probeEvent(t, p).(Open)
	s := lookup(id)
	if err := Write(id, []byte("block")); err != nil {
		t.Fatal(err)
	}
	waitOwner(t, nc.started)
	meshion.Kill(owner)
	waitOwner(t, s.ownerDone)
	waitFinished(t, s)
}

type releaseReplyOwner struct {
	socketProbe
	conn ConnID
}

func (a *releaseReplyOwner) OnSocket(m *meshion.Message) {
	if open, ok := m.Msg.(Open); ok {
		a.conn = open.ID
	}
	a.events <- m.Msg
}

func (a *releaseReplyOwner) OnRelease() error {
	err := Write(a.conn, []byte("last response"))
	Close(a.conn)
	return err
}

func TestOwnerDonePreservesExplicitCloseDrain(t *testing.T) {
	a := &releaseReplyOwner{socketProbe: socketProbe{events: make(chan any, 8)}}
	owner, err := meshion.New(a)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { meshion.Kill(owner) })
	lid, err := Listen(Config{Addr: "127.0.0.1:0"}, I2Framer, owner)
	if err != nil {
		t.Fatal(err)
	}
	listener := lookup(lid)
	nc, err := net.Dial("tcp", listener.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	id := probeEvent(t, &a.socketProbe).(Open).ID
	s := lookup(id)
	meshion.Kill(owner)
	waitOwner(t, meshion.Done(owner))
	_ = nc.SetReadDeadline(time.Now().Add(3 * time.Second))
	got, err := I2Framer.ReadFrame(bufio.NewReader(nc))
	if err != nil || string(got) != "last response" {
		t.Fatalf("Done interrupted explicit drain: response=%q err=%v", got, err)
	}
	waitFinished(t, s)
	waitFinished(t, listener)
}
