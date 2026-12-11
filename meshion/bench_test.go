package meshion

import (
	"testing"
	"time"
)

// 收件体必须静默:默认 OnMessage 会 log,否则测的是日志吞吐。

type benchPong struct {
	ActorBase
	back chan struct{}
}

func (a *benchPong) OnInit() error      { return nil }
func (a *benchPong) OnMessage(*Message) { a.back <- struct{}{} }

type benchEcho struct{ ActorBase }

func (benchEcho) OnInit() error        { return nil }
func (benchEcho) OnMessage(m *Message) { m.Ret(nil, nil) }

type benchTick struct{}
type benchPing struct{}
type benchCall struct{}

func BenchmarkPingPong(b *testing.B) {
	a := &benchPong{back: make(chan struct{}, 1)}
	h, err := New(a)
	if err != nil {
		b.Fatal(err)
	}
	defer Kill(h)
	for b.Loop() {
		if err := Send(h, benchPing{}); err != nil {
			b.Fatal(err)
		}
		<-a.back
	}
}

func BenchmarkPingPongParallel(b *testing.B) {
	b.RunParallel(func(pb *testing.PB) {
		a := &benchPong{back: make(chan struct{}, 1)}
		h, err := New(a)
		if err != nil {
			b.Fatal(err)
		}
		defer Kill(h)
		for pb.Next() {
			if err := Send(h, benchPing{}); err != nil {
				b.Fatal(err)
			}
			<-a.back
		}
	})
}

// 实测(4 核 VM,2026-11):651ns/op、176B、3 allocs。
func BenchmarkCall(b *testing.B) {
	h, err := New(&benchEcho{})
	if err != nil {
		b.Fatal(err)
	}
	defer Kill(h)
	for b.Loop() {
		if _, err := Call(h, benchCall{}, 0); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCallParallel(b *testing.B) {
	b.RunParallel(func(pb *testing.PB) {
		h, err := New(&benchEcho{})
		if err != nil {
			b.Fatal(err)
		}
		defer Kill(h)
		for pb.Next() {
			if _, err := Call(h, benchCall{}, 0); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// 实测(4 核 VM,2026-11):1235ns/op、424B、6 allocs,timer 税 ≈ +580ns。
func BenchmarkCallTimed(b *testing.B) {
	h, err := New(&benchEcho{})
	if err != nil {
		b.Fatal(err)
	}
	defer Kill(h)
	for b.Loop() {
		if _, err := Call(h, benchCall{}, 10*time.Millisecond); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMonitorTick(b *testing.B) {
	const n = 10_000
	ps := make([]*proc, n)
	stuck := &Message{Msg: benchTick{}}
	for i := range ps {
		ps[i] = &proc{handle: Handle(i + 1)}
	}
	old := time.Now().Add(-2 * monitorInterval).UnixNano()
	for i := 0; i < 8; i++ {
		ps[i].monMsg.Store(stuck)
		ps[i].monStart.Store(old)
	}
	rep := map[*proc]*Message{}
	for b.Loop() {
		_, rep = checkEndless(ps, rep)
	}
}

func BenchmarkFanInSend(b *testing.B) {
	h, err := New(&benchEcho{})
	if err != nil {
		b.Fatal(err)
	}
	defer Kill(h)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := Send(h, benchPing{}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkFanInCall(b *testing.B) {
	h, err := New(&benchEcho{})
	if err != nil {
		b.Fatal(err)
	}
	defer Kill(h)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := Call(h, benchCall{}, 0); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkSendByHandle(b *testing.B) {
	h, err := New(&benchEcho{})
	if err != nil {
		b.Fatal(err)
	}
	defer Kill(h)
	for b.Loop() {
		_ = Send(h, benchPing{})
	}
}

func BenchmarkSendByAlias(b *testing.B) {
	h, err := New(&benchEcho{})
	if err != nil {
		b.Fatal(err)
	}
	defer Kill(h)
	if err := Alias(h, "bench-alias"); err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		_ = Send("bench-alias", benchPing{})
	}
}

func BenchmarkNewKill(b *testing.B) {
	for b.Loop() {
		h, err := New(&benchEcho{})
		if err != nil {
			b.Fatal(err)
		}
		Kill(h)
	}
}

func BenchmarkNewKillParallel(b *testing.B) {
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			h, err := New(&benchEcho{})
			if err != nil {
				b.Error(err)
				return
			}
			Kill(h)
		}
	})
}

func BenchmarkFork(b *testing.B) {
	for b.Loop() {
		done := make(chan struct{})
		Fork(func() { close(done) })
		<-done
	}
}

func BenchmarkStats(b *testing.B) {
	const n = 10_000
	hs := make([]Handle, 0, n)
	for i := 0; i < n; i++ {
		h, err := New(&benchEcho{})
		if err != nil {
			b.Fatal(err)
		}
		hs = append(hs, h)
	}
	defer func() {
		for _, h := range hs {
			Kill(h)
		}
	}()
	b.ResetTimer()
	for b.Loop() {
		_ = Stats()
	}
}

// 实测(4 核 VM,2026-11):~9.4µs/op、1785B、24 allocs。
func BenchmarkRequest(b *testing.B) {
	h, err := New(&benchEcho{})
	if err != nil {
		b.Fatal(err)
	}
	defer Kill(h)
	for b.Loop() {
		g := Request(
			RequestItem{h, benchCall{}},
			RequestItem{h, benchCall{}},
			RequestItem{h, benchCall{}},
			RequestItem{h, benchCall{}},
		)
		n := 0
		for range g.Select(time.Second) {
			n++
		}
		if n != 4 {
			b.Fatalf("交付 %d, want 4", n)
		}
	}
}
