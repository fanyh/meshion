package meshion

type Message struct {
	Src     Handle // 0=匿名
	dst     Handle
	session uint32 // 0=Send 无回包;>0=call 回包键
	Msg     any
}

func (m *Message) Ret(val any, err error) {
	if m.session == 0 {
		return
	}
	dst := resolve(m.dst)
	if dst == nil {
		Logger.Printf("[Ret] 迟到回包，收件人已不在: pid handle=%d session=%d", m.dst, m.session)
		return
	}
	dst.retReply(m.session, val, err)
}

func newMessage(src Handle, dst Handle, msg any, s uint32) *Message {
	return &Message{Src: src, dst: dst, session: s, Msg: msg}
}

// SocketEvent 族标记:serve 据此路由到 OnSocket,内核不 import socket 包。
type SocketEvent interface{ SocketEvent() }

// Signal 绕过 mq,同步直调 OnSignal。
type Signal int

const SigExit Signal = 1
