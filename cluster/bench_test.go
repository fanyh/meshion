package cluster

import (
	"net"
	"testing"
	"time"

	"github.com/fanyh/meshion/meshion"
)

type benchPing struct{ Text string }
type benchPong struct{ Text string }

func init() { Register(benchPing{}, benchPong{}) }

type benchEcho struct {
	meshion.ActorBase
}

func (e *benchEcho) OnInit() error { return nil }
func (e *benchEcho) OnMessage(m *meshion.Message) {
	m.Ret(benchPong{Text: m.Msg.(benchPing).Text}, nil)
}

// Fork 往返 380ns/32B/2 allocs(4 核 VM,2026-11),占 RCall 全链路 0.16%。
func BenchmarkForkRoundTrip(b *testing.B) {
	done := make(chan struct{}, 1)
	for b.Loop() {
		meshion.Fork(func() { done <- struct{}{} })
		<-done
	}
}

// 一次请求 encode+decode(每帧 fresh gob 编解码器,重传类型描述):19.5µs/10KB/218 allocs(4 核 VM,2026-11),占 RCall alloc 94%。
func BenchmarkWireCodec(b *testing.B) {
	for b.Loop() {
		buf, err := encode(request{Session: 7, Timeout: time.Second, Target: "echo", Msg: benchPing{Text: "hi"}})
		if err != nil {
			b.Fatal(err)
		}
		var req request
		if err := decode(buf, &req); err != nil {
			b.Fatal(err)
		}
	}
}

// RCall 回环全链路 238µs/22KB/462 allocs(4 核 VM,2026-11),大头 = codec + 回环 socket 系统调用。
func BenchmarkRCall(b *testing.B) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	if err := Start(map[string]any{
		"cluster_node":   "self",
		"cluster_listen": addr,
		"cluster_nodes":  map[string]any{"self": addr},
	}, nil); err != nil {
		b.Fatal(err)
	}
	h, err := meshion.New(&benchEcho{})
	if err != nil {
		b.Fatal(err)
	}
	if err := meshion.Alias(h, "echo"); err != nil {
		b.Fatal(err)
	}
	c := &benchEcho{}
	if _, err := meshion.New(c); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for b.Loop() {
		if _, err := c.RCall("self", "echo", benchPing{Text: "hi"}, time.Second); err != nil {
			b.Fatal(err)
		}
	}
}
