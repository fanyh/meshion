// 装配示范:cluster + gate,hall 鉴权后把连接 Bind 给 role。
//
//	go run ./examples/node        # 另开一个终端:nc 127.0.0.1 8001
package main

import (
	"fmt"
	"log"
	"time"

	"github.com/fanyh/meshion/cluster"
	"github.com/fanyh/meshion/examples/node/msgs"
	"github.com/fanyh/meshion/gate"
	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

type boot struct {
	meshion.ActorBase
	cfg map[string]any
}

func (b *boot) OnInit() error {
	if err := cluster.Start(b.cfg, nil); err != nil {
		return err
	}

	hallH, err := meshion.New(&hall{})
	if err != nil {
		return err
	}

	g, err := meshion.New(&gate.Gate{
		Watchdog: hallH,
		Cfg: gate.Config{
			Listen:   b.cfg["gate_listen"].(string),
			MaxConns: b.cfg["gate_max_conns"].(int),
		},
	})
	if err != nil {
		return err
	}
	return meshion.Alias(g, "gate")
}

type hall struct {
	meshion.ActorBase
}

func (h *hall) OnInit() error { return nil }

func (h *hall) OnMessage(msg *meshion.Message) {
	switch v := msg.Msg.(type) {
	case gate.Packet:
		id := string(v.Data)
		r, err := meshion.New(&role{id: id, conn: v.Conn})
		if err != nil {
			_ = meshion.Send("gate", gate.Kick{Conn: v.Conn})
			return
		}
		if _, err := h.Call("gate", gate.Bind{Conn: v.Conn, Target: r}, 3*time.Second); err != nil {
			meshion.Kill(r)
			return
		}
		_ = meshion.Alias(r, "role:"+id)
		_ = socket.Write(v.Conn, []byte("welcome "+id))
	case gate.Closed:
		fmt.Printf("[hall] 鉴权前就断了: conn=%d\n", v.Conn)
	}
}

type role struct {
	meshion.ActorBase
	id   string
	conn gate.ConnID
}

func (r *role) OnInit() error { return nil }

func (r *role) OnMessage(msg *meshion.Message) {
	switch v := msg.Msg.(type) {
	case gate.Packet:
		if err := r.RSend("node2", "role:"+r.id, msgs.Chat{From: r.id, Text: string(v.Data)}); err != nil {
			fmt.Printf("[role %s] 远程投递失败: %v\n", r.id, err)
		}
		_ = socket.Write(r.conn, append([]byte("echo "), v.Data...))
	case msgs.Chat:
		_ = socket.Write(r.conn, []byte(v.From+": "+v.Text))
	case gate.Closed:
		meshion.Kill(r.Self())
	}
}

func main() {
	cfg := map[string]any{
		"cluster_node":   "node1",
		"cluster_listen": "127.0.0.1:7001",
		"cluster_nodes":  map[string]any{"node1": "127.0.0.1:7001"},
		"gate_listen":    "127.0.0.1:8001",
		"gate_max_conns": 10000,
	}
	if err := meshion.Start(cfg, &boot{cfg: cfg}); err != nil {
		log.Fatalf("[main] start: %v", err)
	}
	meshion.Run()
}

// gate 的帧是 2 字节大端长度前缀 + 载荷,裸 nc 要自己拼:
//
//	printf '\x00\x08abc' | nc 127.0.0.1 8001
