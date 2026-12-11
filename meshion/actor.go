package meshion

import "time"

type Actor interface {
	bind(Handle)
	// 失败时 OnRelease 也跑一次(New 返回前同步),须能处理半初始化状态。
	OnInit() error
	OnMessage(msg *Message)
	OnSocket(msg *Message)
	// OnSignal 绕 mq 与 OnMessage 并发:串行域卡死时信号仍能进来,只做原子/投递。
	OnSignal(msg *Message)
	OnRelease() error
}

type ActorBase struct {
	h Handle
}

func (ActorBase) OnSocket(msg *Message) {
	Logger.Printf("[base] 未订阅的 socket 事件: %T", msg.Msg)
}

func (ActorBase) OnSignal(msg *Message) {
	Logger.Printf("[base] 未订阅的信号: %v", msg.Msg)
}

func (ActorBase) OnMessage(msg *Message) {
	Logger.Printf("[base] 未处理的消息: %T src=%d", msg.Msg, msg.Src)
}

func (ActorBase) OnRelease() error { return nil }

func (b *ActorBase) Self() Handle { return b.h }

func (b *ActorBase) source() Handle {
	if b.h == 0 {
		Logger.Printf("[base] 零值 ActorBase 被使用（未 New 先用？）")
	}
	return b.h
}

func (b *ActorBase) Send(target any, msg any) error {
	return send(b.source(), target, msg)
}

func (b *ActorBase) Call(target any, msg any, timeout time.Duration) (any, error) {
	return call(b.source(), target, msg, timeout)
}

func (b *ActorBase) RSend(node string, target any, msg any) error {
	h := remote.Load()
	if h == nil || h.Send == nil {
		Logger.Printf("[remote] 远程未启用, RSend 放弃: node=%s", node)
		return ErrNoService
	}
	return h.Send(node, target, msg)
}

func (b *ActorBase) RCall(node string, target any, msg any, timeout time.Duration) (any, error) {
	h := remote.Load()
	if h == nil || h.Call == nil {
		Logger.Printf("[remote] 远程未启用, RCall 放弃: node=%s", node)
		return nil, ErrNoService
	}
	return h.Call(node, target, msg, timeout)
}

func (b *ActorBase) bind(h Handle) { b.h = h }
