// Package gate 网关 actor:包一个监听 socket,socket 事件回到 Gate 自己的 OnSocket;帧转投 Watchdog,鉴权后 Call(gate, Bind) 移交所有权。
package gate

import (
	"fmt"
	"log"
	"os"
	"time"

	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

var Logger = log.New(os.Stderr, "[gate]", log.LstdFlags|log.Lmsgprefix|log.Lshortfile)

type ConnID = socket.ConnID

type Packet struct {
	Conn ConnID
	Data []byte
}

// Closed 转投给断连那一刻的绑定目标。
type Closed struct {
	Conn ConnID
}

// Bind(Call 型)移交连接所有权给 Target,返回时此后帧已走新 owner;查无连接 Ret ErrNoService。
type Bind struct {
	Conn   ConnID
	Target any
}

type Kick struct {
	Conn ConnID
}

type Config struct {
	Listen   string
	MaxConns int // 0 = 1024,与 socket 全局软上限独立
	Timeout  time.Duration
}

type Gate struct {
	meshion.ActorBase
	Cfg      Config
	Watchdog meshion.Handle

	lid   socket.ConnID
	conns map[ConnID]any // conn → 当前 owner
}

func (g *Gate) OnInit() error {
	if g.Cfg.Listen == "" {
		return fmt.Errorf("gate: 缺 Cfg.Listen")
	}
	if g.Watchdog == 0 {
		return fmt.Errorf("gate: 缺 Watchdog")
	}
	if g.Cfg.MaxConns <= 0 {
		g.Cfg.MaxConns = 1024
	}
	g.conns = map[ConnID]any{} // Open 事件在 Init 返回前已排队,先建表
	lid, err := socket.Listen(socket.Config{
		Addr:    g.Cfg.Listen,
		Timeout: g.Cfg.Timeout,
	}, socket.I2Framer, g.Self()) // 公网 = I2
	if err != nil {
		return err
	}
	g.lid = lid
	return nil
}

func (g *Gate) OnSocket(m *meshion.Message) {
	switch v := m.Msg.(type) {
	case socket.Open:
		if len(g.conns) >= g.Cfg.MaxConns {
			socket.Close(v.ID)
			return
		}
		g.conns[v.ID] = g.Watchdog
	case socket.Data:
		target, ok := g.conns[v.ID]
		if !ok {
			return
		}
		if err := meshion.Send(target, Packet{Conn: v.ID, Data: v.Data}); err != nil {
			socket.Close(v.ID)
		}
	case socket.Closed:
		socket.Close(v.ID)
		target, ok := g.conns[v.ID]
		delete(g.conns, v.ID)
		if ok {
			_ = meshion.Send(target, Closed{Conn: v.ID})
		}
	case socket.Error: // 监听异常关闭:已有连接不受影响
		Logger.Printf(" 监听异常关闭: listen=%s lid=%d err=%v", g.Cfg.Listen, v.ID, v.Err)
	}
}

func (g *Gate) OnMessage(m *meshion.Message) {
	switch v := m.Msg.(type) {
	case Bind:
		m.Ret(nil, g.bind(v))
	case Kick:
		socket.Close(v.Conn)
	default:
		Logger.Printf(" 未知消息类型 %T, 丢弃", m.Msg)
		m.Ret(nil, meshion.ErrNoService)
	}
}

func (g *Gate) bind(b Bind) error {
	if _, ok := g.conns[b.Conn]; !ok {
		return meshion.ErrNoService
	}
	g.conns[b.Conn] = b.Target
	return nil
}

func (g *Gate) OnRelease() error {
	for id := range g.conns {
		socket.Close(id)
	}
	socket.Close(g.lid)
	return nil
}
