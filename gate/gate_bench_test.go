package gate_test

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"testing"

	"github.com/fanyh/meshion/gate"
	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

// echoer 原样回写:前门全链路(client → TCP → gate I2 帧 → Packet 转投 → socket.Write → netpoll → client)的 RTT 底座。
type echoer struct {
	meshion.ActorBase
}

func (e *echoer) OnInit() error { return nil }

func (e *echoer) OnMessage(m *meshion.Message) {
	if v, ok := m.Msg.(gate.Packet); ok {
		_ = socket.Write(v.Conn, v.Data)
	}
}

type bclient struct {
	nc net.Conn
	r  *bufio.Reader
}

func (c *bclient) roundtrip(b *testing.B, s string) {
	var hdr [2]byte
	binary.BigEndian.PutUint16(hdr[:], uint16(len(s)))
	if _, err := c.nc.Write(append(hdr[:], s...)); err != nil {
		b.Error(err)
		return
	}
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		b.Error(err)
		return
	}
	body := make([]byte, binary.BigEndian.Uint16(hdr[:]))
	if _, err := io.ReadFull(c.r, body); err != nil {
		b.Error(err)
	}
}

func BenchmarkGateEchoRTT(b *testing.B) {
	eh, err := meshion.New(&echoer{})
	if err != nil {
		b.Fatal(err)
	}
	defer meshion.Kill(eh)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	gh, err := meshion.New(&gate.Gate{Watchdog: eh, Cfg: gate.Config{Listen: addr}})
	if err != nil {
		b.Fatal(err)
	}
	defer meshion.Kill(gh)

	b.RunParallel(func(pb *testing.PB) {
		nc, err := net.Dial("tcp", addr)
		if err != nil {
			b.Error(err)
			return
		}
		defer nc.Close()
		c := &bclient{nc: nc, r: bufio.NewReader(nc)}
		for pb.Next() {
			c.roundtrip(b, "bench-frame")
		}
	})
}
