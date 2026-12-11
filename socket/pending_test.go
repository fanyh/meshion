package socket

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/fanyh/meshion/meshion"
)

type socketProbe struct {
	meshion.ActorBase
	events chan any
}

func (p *socketProbe) OnInit() error               { return nil }
func (p *socketProbe) OnSocket(m *meshion.Message) { p.events <- m.Msg }

func newProbe(t *testing.T) (*socketProbe, meshion.Handle) {
	t.Helper()
	p := &socketProbe{events: make(chan any, 128)}
	h, err := meshion.New(p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { meshion.Kill(h) })
	return p, h
}

func probeEvent(t *testing.T, p *socketProbe) any {
	t.Helper()
	select {
	case ev := <-p.events:
		return ev
	case <-time.After(3 * time.Second):
		t.Fatal("socket event timeout")
		return nil
	}
}

func probePair(t *testing.T, framer Framer, timeout time.Duration) (*socketProbe, *net.TCPConn, ConnID) {
	t.Helper()
	p, owner := newProbe(t)
	lid, err := Listen(Config{Addr: "127.0.0.1:0", Timeout: timeout}, framer, owner)
	if err != nil {
		t.Fatal(err)
	}
	nc, err := net.Dial("tcp", lookup(lid).ln.Addr().String())
	if err != nil {
		Close(lid)
		t.Fatal(err)
	}
	id := probeEvent(t, p).(Open).ID
	t.Cleanup(func() {
		Close(id)
		_ = nc.Close()
		Close(lid)
	})
	return p, nc.(*net.TCPConn), id
}

func waitReleased(t *testing.T, id ConnID) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for lookup(id) != nil {
		if time.Now().After(deadline) {
			t.Fatalf("socket %d was not released", id)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestWriteBacklogWatermarkUsesOnlyBytes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		frames    int
		bytes     int64
		wantBytes int64
	}{
		{"below threshold", 1, 63, 64},
		{"many frames below threshold", 2048, 63, 64},
		{"at threshold", 1, 64, 128},
		{"above threshold", 1, 100, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &sock{
				id: ConnID(nextID.Add(1)), framer: I4Framer,
				pending: make([]net.Buffers, tc.frames-1), bytes: tc.bytes - 5,
				watchBytes: 64, wake: make(chan struct{}, 1),
			}
			slots.Store(s.id, s)
			defer slots.Delete(s.id)
			if err := Write(s.id, []byte("x")); err != nil {
				t.Fatal(err)
			}
			if s.watchBytes != tc.wantBytes {
				t.Fatalf("byte watermark = %d, want %d", s.watchBytes, tc.wantBytes)
			}
		})
	}
}

func TestHalfCloseReplyThenClose(t *testing.T) {
	p, nc, id := probePair(t, I2Framer, time.Second)
	s := lookup(id)
	s.mu.Lock()
	preallocated := len(s.pending) != 0 || cap(s.pending) != 0
	s.mu.Unlock()
	if preallocated {
		t.Fatal("idle connection must not preallocate pending slots")
	}
	if err := nc.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if ev := probeEvent(t, p).(Closed); ev.ID != id || s.closing.Load() {
		t.Fatalf("EOF = %+v", ev)
	}
	for _, msg := range []string{"response1", "response2"} {
		if err := Write(id, []byte(msg)); err != nil {
			t.Fatal(err)
		}
	}
	Close(id)
	if err := Write(id, []byte("late")); !errors.Is(err, ErrNoConn) {
		t.Fatalf("Write after Close = %v", err)
	}
	_ = nc.SetReadDeadline(time.Now().Add(3 * time.Second))
	r := bufio.NewReader(nc)
	for _, want := range []string{"response1", "response2"} {
		got, err := I2Framer.ReadFrame(r)
		if err != nil || string(got) != want {
			t.Fatalf("response = %q, %v; want %q", got, err, want)
		}
	}
	if _, err := I2Framer.ReadFrame(r); !errors.Is(err, io.EOF) {
		t.Fatalf("after drain = %v", err)
	}
	waitReleased(t, id)
	select {
	case ev := <-p.events:
		t.Fatalf("duplicate event after EOF and Close: %T", ev)
	default:
	}
}

func TestDataThenFINOrder(t *testing.T) {
	p, nc, id := probePair(t, LineFramer, time.Second)
	_, _ = nc.Write([]byte("one\ntwo\n"))
	_ = nc.CloseWrite()
	for _, want := range []string{"one\n", "two\n"} {
		got := probeEvent(t, p).(Data)
		if string(got.Data) != want {
			t.Fatalf("Data = %q, want %q", got.Data, want)
		}
	}
	if ev := probeEvent(t, p).(Closed); ev.ID != id || lookup(id) == nil {
		t.Fatalf("FIN = %+v", ev)
	}
	Close(id)
	waitReleased(t, id)
}

func TestFINAndRST(t *testing.T) {
	for _, rst := range []bool{false, true} {
		t.Run(fmt.Sprintf("rst=%v", rst), func(t *testing.T) {
			p, nc, id := probePair(t, I2Framer, time.Second)
			s := lookup(id)
			if rst {
				if err := nc.SetLinger(0); err != nil {
					t.Fatal(err)
				}
			}
			_ = nc.Close()
			if got := probeEvent(t, p).(Closed); got.ID != id {
				t.Fatalf("Closed = %+v, want id=%d", got, id)
			}
			if rst {
				waitFinished(t, s)
			} else if s.closed() {
				t.Fatal("FIN must leave write direction available until Close")
			}
			Close(id)
			waitReleased(t, id)
		})
	}
}

func TestTruncatedFramesAreNotHalfClose(t *testing.T) {
	for _, tc := range []struct {
		name   string
		framer Framer
		data   []byte
	}{
		{"I2", I2Framer, []byte{0, 3}},
		{"I4", I4Framer, []byte{0, 0, 0, 3}},
		{"Line", LineFramer, []byte("missing newline")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, nc, id := probePair(t, tc.framer, time.Second)
			s := lookup(id)
			_, _ = nc.Write(tc.data)
			_ = nc.CloseWrite()
			if got := probeEvent(t, p).(Closed); got.ID != id {
				t.Fatalf("truncated frame = %+v", got)
			}
			waitFinished(t, s)
		})
	}
}

func TestCloseDrainsWhileReadBlocked(t *testing.T) {
	p, nc, id := probePair(t, I2Framer, time.Second)
	if err := Write(id, []byte("last response")); err != nil {
		t.Fatal(err)
	}
	Close(id)
	_ = nc.SetReadDeadline(time.Now().Add(3 * time.Second))
	got, err := I2Framer.ReadFrame(bufio.NewReader(nc))
	if err != nil || string(got) != "last response" {
		t.Fatalf("last response = %q, %v", got, err)
	}
	_ = probeEvent(t, p).(Closed)
	waitReleased(t, id)
}

func TestCloseUsesOneDrainDeadline(t *testing.T) {
	p, nc, id := probePair(t, I2Framer, 80*time.Millisecond)
	_ = nc.SetReadBuffer(1024)
	big := make([]byte, 60000)
	for i := 0; i < 400; i++ {
		if err := Write(id, big); err != nil {
			if !errors.Is(err, ErrNoConn) {
				t.Fatal(err)
			}
			break
		}
	}
	started := time.Now()
	Close(id)
	waitReleased(t, id)
	if time.Since(started) > time.Second {
		t.Fatal("Close must not extend deadline for every batch")
	}
	_ = probeEvent(t, p).(Closed)
}

func TestPendingConcurrentWriteClose(t *testing.T) {
	p, nc, id := probePair(t, I2Framer, time.Second)
	readDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, nc)
		close(readDone)
	}()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 200; j++ {
				_ = Write(id, []byte("payload"))
			}
		}()
	}
	close(start)
	Close(id)
	wg.Wait()
	waitReleased(t, id)
	_ = probeEvent(t, p).(Closed)
	select {
	case <-readDone:
	case <-time.After(3 * time.Second):
		t.Fatal("remote reader did not exit")
	}
}

func TestGlobalSocketLimitAndFailureAccounting(t *testing.T) {
	_, owner := newProbe(t)
	oldLimit := socketMax.Load()
	defer socketMax.Store(oldLimit)
	baseline := socketCount.Load()
	if err := SetMaxSockets(int64(baseline) + 2); err != nil {
		t.Fatal(err)
	}
	first, err := Listen(Config{Addr: "127.0.0.1:0"}, I2Framer, owner)
	if err != nil {
		t.Fatal(err)
	}
	defer Close(first)
	second, err := Listen(Config{Addr: "127.0.0.1:0"}, I2Framer, owner)
	if err != nil {
		t.Fatal(err)
	}
	defer Close(second)
	if _, err := Listen(Config{Addr: "127.0.0.1:0"}, I2Framer, owner); !errors.Is(err, ErrSocketLimit) {
		t.Fatalf("global Listen limit = %v", err)
	}
	if _, err := Connect(Config{Addr: "127.0.0.1:0"}, I2Framer, owner); !errors.Is(err, ErrSocketLimit) {
		t.Fatalf("global Connect limit = %v", err)
	}
	Close(second)
	before := socketCount.Load()
	if _, err := Listen(Config{Addr: lookup(first).ln.Addr().String()}, I2Framer, owner); err == nil {
		t.Fatal("Listen on occupied port should fail")
	}
	if socketCount.Load() != before {
		t.Fatal("failed Listen leaked reservation")
	}
	if _, err := Connect(Config{Addr: "127.0.0.1:0", Timeout: time.Millisecond}, I2Framer, owner); err == nil {
		t.Fatal("Dial should fail")
	}
	if socketCount.Load() != before {
		t.Fatal("failed Dial leaked reservation")
	}
	if err := SetMaxSockets(0); !errors.Is(err, ErrInvalidLimit) {
		t.Fatalf("invalid limit = %v", err)
	}
}

func TestSocketLimitUint32Range(t *testing.T) {
	oldLimit := socketMax.Load()
	defer socketMax.Store(oldLimit)
	for _, invalid := range []int64{0, -1, int64(^uint32(0)) + 1} {
		if err := SetMaxSockets(invalid); !errors.Is(err, ErrInvalidLimit) {
			t.Fatalf("SetMaxSockets(%d) = %v", invalid, err)
		}
		if socketMax.Load() != oldLimit {
			t.Fatal("invalid limit must not change configuration")
		}
	}
	if err := SetMaxSockets(int64(^uint32(0))); err != nil {
		t.Fatal(err)
	}
	if socketMax.Load() != ^uint32(0) {
		t.Fatal("uint32 upper bound was truncated")
	}
}

type blockedWriteConn struct {
	started chan struct{}
	resume  chan struct{}
	once    sync.Once
	data    bytes.Buffer
}

func (c *blockedWriteConn) Read([]byte) (int, error) { return 0, io.EOF }
func (c *blockedWriteConn) Write(p []byte) (int, error) {
	c.once.Do(func() {
		close(c.started)
		<-c.resume
	})
	return c.data.Write(p)
}
func (c *blockedWriteConn) Close() error                     { return nil }
func (c *blockedWriteConn) LocalAddr() net.Addr              { return nil }
func (c *blockedWriteConn) RemoteAddr() net.Addr             { return nil }
func (c *blockedWriteConn) SetDeadline(time.Time) error      { return nil }
func (c *blockedWriteConn) SetReadDeadline(time.Time) error  { return nil }
func (c *blockedWriteConn) SetWriteDeadline(time.Time) error { return nil }

func TestPendingAccumulatesDuringWriteAndPreservesFrames(t *testing.T) {
	nc := &blockedWriteConn{started: make(chan struct{}), resume: make(chan struct{})}
	if !reserveSocket() {
		t.Fatal("reservation failed")
	}
	s := &sock{
		id: ConnID(nextID.Add(1)), cfg: Config{Timeout: time.Second}, framer: I2Framer,
		nc: nc, wake: make(chan struct{}, 1), done: make(chan struct{}),
		watchBytes: writeWatchBytes,
	}
	slots.Store(s.id, s)
	writerDone := make(chan struct{})
	go func() {
		s.writeLoop()
		close(writerDone)
	}()
	var resumeOnce sync.Once
	resume := func() { resumeOnce.Do(func() { close(nc.resume) }) }
	t.Cleanup(func() { resume(); Close(s.id) })
	if err := Write(s.id, []byte("first")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-nc.started:
	case <-time.After(time.Second):
		t.Fatal("writer did not start")
	}
	const frames = 1200 // 超过 1024，验证无固定队列上限
	for i := 0; i < frames; i++ {
		if err := Write(s.id, []byte(fmt.Sprintf("frame-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	s.mu.Lock()
	queued, heldBytes := len(s.pending), s.bytes
	s.mu.Unlock()
	if queued != frames || heldBytes <= 0 {
		t.Fatalf("pending=%d bytes=%d", queued, heldBytes)
	}
	Close(s.id)
	resume()
	select {
	case <-writerDone:
	case <-time.After(3 * time.Second):
		t.Fatal("writer failed to drain")
	}
	r := bufio.NewReader(bytes.NewReader(nc.data.Bytes()))
	for i := -1; i < frames; i++ {
		want := "first"
		if i >= 0 {
			want = fmt.Sprintf("frame-%d", i)
		}
		got, err := I2Framer.ReadFrame(r)
		if err != nil || string(got) != want {
			t.Fatalf("frame %d = %q, %v; want %q", i, got, err, want)
		}
	}
	if _, err := I2Framer.ReadFrame(r); !errors.Is(err, io.EOF) {
		t.Fatalf("unexpected trailing data: %v", err)
	}
	if lookup(s.id) != nil {
		t.Fatal("drained socket was not released")
	}
}

func TestBatchLargeFrameKeepsOrder(t *testing.T) {
	nc := &blockedWriteConn{started: make(chan struct{}), resume: make(chan struct{})}
	close(nc.resume)
	s := &sock{nc: nc, cfg: Config{Timeout: time.Second}}
	want := [][]byte{[]byte("before"), make([]byte, batchBytes+1), {}, []byte("after")}
	var batch []net.Buffers
	for _, payload := range want {
		frame, err := I4Framer.WriteFrame(payload)
		if err != nil {
			t.Fatal(err)
		}
		batch = append(batch, frame)
		for _, b := range frame {
			s.bytes += int64(len(b))
		}
	}
	if err := s.writeBatch(batch, s.bytes); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(bytes.NewReader(nc.data.Bytes()))
	for i, payload := range want {
		got, err := I4Framer.ReadFrame(r)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("frame %d: size=%d err=%v", i, len(got), err)
		}
	}
	if s.bytes != 0 {
		t.Fatal("completed batch should release observed backlog bytes")
	}
}

func TestFinishSignalsEmptyPending(t *testing.T) {
	nc, peer := net.Pipe()
	defer peer.Close()
	if !reserveSocket() {
		t.Fatal("reservation failed")
	}
	s := &sock{
		id: ConnID(nextID.Add(1)), nc: nc,
		wake: make(chan struct{}, 1), done: make(chan struct{}),
	}
	slots.Store(s.id, s)
	s.finish()
	select {
	case <-s.wake:
	default:
		t.Fatal("finish must signal the writer even when no data is pending")
	}
	if !s.closing.Load() || lookup(s.id) != nil {
		t.Fatal("writer wake must observe closed input and released slot")
	}
}

func TestBatchReleasesAllReferencesOnWriteError(t *testing.T) {
	nc, peer := net.Pipe()
	defer nc.Close()
	_ = peer.Close()
	s := &sock{nc: nc, cfg: Config{Timeout: time.Second}}
	var batch []net.Buffers
	for i := 0; i < 3; i++ {
		frame, err := I2Framer.WriteFrame([]byte("payload"))
		if err != nil {
			t.Fatal(err)
		}
		batch = append(batch, frame)
		for _, b := range frame {
			s.bytes += int64(len(b))
		}
	}
	if err := s.writeBatch(batch, s.bytes); err == nil {
		t.Fatal("write to closed peer should fail")
	}
	for i, frame := range batch {
		if frame != nil {
			t.Fatalf("failed batch retains frame %d", i)
		}
	}
	if s.bytes != 0 {
		t.Fatal("failed batch did not settle observed byte count")
	}
}
