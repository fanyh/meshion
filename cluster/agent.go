package cluster

import (
	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

type agent struct {
	meshion.ActorBase
	conn     socket.ConnID
	protocol Protocol
	decoder  func([]byte) (*Request, error)
}

func (a *agent) OnInit() error {
	if a.protocol == nil {
		a.protocol = GobProtocol
	}
	a.decoder = a.protocol.NewRequestDecoder()
	return nil
}

func (a *agent) OnSocket(m *meshion.Message) {
	switch v := m.Msg.(type) {
	case socket.Data:
		a.onData(v.Data)
	case socket.Closed:
		meshion.Kill(a.Self())
	default:
		Logger.Printf(" 未知 socket 事件 %T, 丢弃", m.Msg)
	}
}

func (a *agent) OnRelease() error {
	socket.Close(a.conn)
	return nil
}

func (a *agent) onData(data []byte) {
	req, err := a.decoder(data)
	if err != nil {
		Logger.Printf(" 入站帧解不开, 断连: conn=%d err=%v", a.conn, err)
		socket.Close(a.conn)
		return
	}
	if req == nil {
		return
	}
	if name, ok := req.Target.(NameQuery); ok {
		if h, exists := meshion.Query(string(name)); exists {
			a.reply(req.Session, int64(h), nil)
		} else {
			a.reply(req.Session, nil, meshion.ErrNoService)
		}
		return
	}
	if req.Push {
		if err := meshion.Send(req.Target, req.Msg); err != nil {
			Logger.Printf(" 入站 Send 收件人不在: target=%v msg=%T", req.Target, req.Msg)
		}
		return
	}
	meshion.Fork(func() { a.answer(*req) })
}

func (a *agent) answer(req request) {
	val, err := meshion.Call(req.Target, req.Msg, req.Timeout)
	a.reply(req.Session, val, err)
}

func (a *agent) reply(session uint32, val any, err error) {
	b, encErr := a.protocol.EncodeResponse(Response{Session: session, Val: val, Err: err})
	if encErr != nil {
		if b, encErr = a.protocol.EncodeResponse(Response{Session: session, Err: encErr}); encErr != nil {
			Logger.Printf(" 错误回包也无法编码: conn=%d err=%v", a.conn, encErr)
			socket.Close(a.conn)
			return
		}
	}
	if err := socket.Write(a.conn, b); err != nil {
		Logger.Printf(" 回包写失败, 断连: conn=%d err=%v", a.conn, err)
		socket.Close(a.conn)
	}
}
