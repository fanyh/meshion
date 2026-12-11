package cluster

import (
	"errors"

	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

type sender struct {
	meshion.ActorBase
	node string
	addr string
	cfg  config

	cid      socket.ConnID
	pending  map[uint32]*meshion.Message
	nextSess uint32
	decoder  func([]byte) (*Response, error)
}

func (s *sender) OnInit() error {
	if s.cfg.protocol == nil {
		s.cfg.protocol = GobProtocol
	}
	s.pending = map[uint32]*meshion.Message{}
	s.decoder = s.cfg.protocol.NewResponseDecoder()
	return nil
}

func (s *sender) OnSocket(m *meshion.Message) {
	switch v := m.Msg.(type) {
	case socket.Open:
	case socket.Data:
		if v.ID == s.cid {
			s.onData(v.Data)
		}
	case socket.Closed:
		if v.ID == s.cid {
			s.dropPending()
		}
	default:
		Logger.Printf(" 未知 socket 事件 %T, 丢弃: node=%s", m.Msg, s.node)
	}
}

func (s *sender) OnMessage(m *meshion.Message) {
	switch v := m.Msg.(type) {
	case routing:
		s.request(m, v)
	case posting:
		s.post(v)
	default:
		Logger.Printf(" 未知消息类型 %T, 丢弃: node=%s", m.Msg, s.node)
		m.Ret(nil, meshion.ErrNoService)
	}
}

func (s *sender) OnRelease() error {
	if s.cid != 0 {
		socket.Close(s.cid)
	}
	return nil
}

func (s *sender) request(msg *meshion.Message, r routing) {
	if !s.connect() {
		msg.Ret(nil, meshion.ErrNoService)
		return
	}
	session := s.reserve(msg)
	b, err := s.cfg.protocol.EncodeRequest(request{
		Session: session,
		Timeout: r.timeout,
		Target:  r.target,
		Msg:     r.msg,
	})
	if err != nil {
		s.fulfill(session)
		msg.Ret(nil, err)
		return
	}
	if err := socket.Write(s.cid, b); err != nil {
		s.fulfill(session)
		if errors.Is(err, socket.ErrNoConn) {
			err = meshion.ErrNoService
		}
		msg.Ret(nil, err)
	}
}

func (s *sender) post(p posting) {
	if !s.connect() {
		return
	}
	b, err := s.cfg.protocol.EncodeRequest(request{
		Push:    true,
		Session: s.nextSession(), // Skynet 大 push 需要独立分片身份；Gob 编码时归零
		Target:  p.target,
		Msg:     p.msg,
	})
	if err != nil {
		Logger.Printf(" Send 型参数不可序列化, 丢弃: node=%s msg=%T err=%v", s.node, p.msg, err)
		return
	}
	if err := socket.Write(s.cid, b); err != nil {
		Logger.Printf(" Send 写失败: node=%s err=%v", s.node, err)
	}
}

func (s *sender) connect() bool {
	if s.cid != 0 {
		return true
	}
	sockCfg := s.cfg.sock
	sockCfg.Addr = s.addr
	cid, err := socket.Connect(sockCfg, s.cfg.protocol.ConnectFramer(), s.Self())
	if err != nil {
		Logger.Printf(" sender 拨号失败: node=%s addr=%s err=%v", s.node, s.addr, err)
		return false
	}
	s.cid = cid
	return true
}

func (s *sender) dropPending() {
	socket.Close(s.cid)
	pending := s.pending
	s.pending = map[uint32]*meshion.Message{}
	s.cid = 0
	s.decoder = s.cfg.protocol.NewResponseDecoder()
	for _, msg := range pending {
		msg.Ret(nil, meshion.ErrNoService)
	}
}

func (s *sender) onData(data []byte) {
	resp, err := s.decoder(data)
	if err != nil {
		Logger.Printf(" 回包解不开, 断连: node=%s err=%v", s.node, err)
		s.dropPending()
		return
	}
	if resp == nil {
		return
	}
	msg := s.fulfill(resp.Session)
	if msg == nil {
		Logger.Printf(" 迟到/重复回包, 丢弃: node=%s session=%d", s.node, resp.Session)
		return
	}
	msg.Ret(resp.Val, resp.Err)
}

// 号源自持(core 的 session 私有)。回绕跳过表内占用号:覆写会把迟到回包认给新调用方。
func (s *sender) reserve(msg *meshion.Message) uint32 {
	session := s.nextSession()
	s.pending[session] = msg
	return session
}

func (s *sender) nextSession() uint32 {
	for {
		s.nextSess++
		if s.nextSess == 0 || s.nextSess > 0x7fffffff {
			s.nextSess = 1
		}
		if _, taken := s.pending[s.nextSess]; !taken {
			return s.nextSess
		}
	}
}

func (s *sender) fulfill(session uint32) *meshion.Message {
	msg := s.pending[session]
	delete(s.pending, session)
	return msg
}
