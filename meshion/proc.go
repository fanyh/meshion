package meshion

import (
	"sync"
	"sync/atomic"
	"time"
)

type proc struct {
	handle Handle
	done   chan struct{}

	m mq

	sessMu   sync.Mutex
	nextSess uint32
	sessions map[uint32]chan Result // 入站在途账;nil 值=墓碑(调用方已放弃)

	alias string // aliasesMu 保护

	actor Actor

	served atomic.Int64
	busyNS atomic.Int64

	monMsg   atomic.Pointer[Message]
	monStart atomic.Int64 // 写序见 checkEndless
}

type Result struct {
	Val any
	Err error
}

func newProc(a Actor) (*proc, error) {
	h := allocHandle()
	p := &proc{handle: h, actor: a, m: newMq(), sessions: map[uint32]chan Result{}, done: make(chan struct{})}
	if !bindHandle(h, p) {
		Logger.Printf("[new] 绑定失败, 放弃创建 %T: handle=%d", a, h)
		return nil, ErrClosed
	}
	a.bind(h)
	if err := p.init(); err != nil {
		p.m.exit()
		p.onExit()
		releaseHandle(p.handle)
		return nil, err
	}
	Logger.Printf("[new] create actor=%T handle=%d", a, p.handle)
	return p, nil
}

// 必须显式赋 named return err:不赋则返回 nil,ErrNewPanic 判不出。
func (p *proc) init() (err error) {
	defer func() {
		if r := recover(); r != nil {
			Logger.Printf("[panic] OnInit 业务 panic: %v", r)
			err = ErrNewPanic
		}
	}()
	return p.actor.OnInit()
}

func (p *proc) push(source Handle, msg any, session uint32) error {
	return p.m.push(newMessage(source, p.handle, msg, session))
}

func (p *proc) loop() {
	labelSelf(p.handle)
	defer releaseHandle(p.handle) // 退出末步：出表 + 带走自己的名字（onExit 之后）
	defer p.onExit()
	for {
		msg, watch := p.m.pop()
		if msg == nil {
			return
		}
		if watch > 0 {
			Logger.Printf("[mq] pid handle=%d 堆积 %d 条（消费过慢？）", p.handle, watch)
		}
		p.serve(msg)
	}
}

func (p *proc) serve(msg *Message) {
	// pop 之后、分发之前可能已 exit:残留不消费
	if p.m.exiting.Load() {
		return
	}
	defer func() {
		p.monMsg.Store(nil)
		if r := recover(); r != nil {
			logRecovered(p, r, "处理消息时")
			msg.Ret(nil, ErrCallFailed)
		}
	}()
	t0 := time.Now()
	p.monStart.Store(int64(time.Since(processStart)))
	p.monMsg.Store(msg)
	switch msg.Msg.(type) {
	case SocketEvent:
		p.actor.OnSocket(msg)
	default:
		p.actor.OnMessage(msg)
	}
	d := time.Since(t0)
	p.served.Add(1)
	p.busyNS.Add(int64(d))
}

func (p *proc) single(msg *Message) {
	defer func() {
		if r := recover(); r != nil {
			logRecovered(p, r, "处理 signal 时")
		}
	}()
	if p.m.exiting.Load() {
		return
	}
	p.actor.OnSignal(msg)
}

// wakeupCalls 先 defer 故最后跑:OnRelease panic 也必须清算在途 call。
func (p *proc) onExit() {
	defer p.wakeupCalls()
	defer func() {
		if r := recover(); r != nil {
			logRecovered(p, r, "OnRelease 时")
		}
	}()
	if err := p.actor.OnRelease(); err != nil {
		Logger.Printf("[release] OnRelease 返回错误: handle=%d err=%v", p.handle, err)
	}
}

// 回绕遇占号(活等待或墓碑)跳过:墓碑使号不复用,迟到回包不会误投新请求。
func (p *proc) allocSession() (uint32, chan Result) {
	p.sessMu.Lock()
	defer p.sessMu.Unlock()
	for {
		p.nextSess++
		if p.nextSess == 0 || p.nextSess > 0x7fffffff {
			p.nextSess = 1
		}
		if _, taken := p.sessions[p.nextSess]; !taken {
			break
		}
	}
	ch := make(chan Result, 1)
	p.sessions[p.nextSess] = ch
	return p.nextSess, ch
}

// 仅当表项仍是自己的 chan 才立碑:回包可能已抢先删账。
func (p *proc) dropSession(session uint32, ch chan Result) {
	p.sessMu.Lock()
	if p.sessions[session] == ch {
		p.sessions[session] = nil
	}
	p.sessMu.Unlock()
}

// releaseSession 仅用于消息未投出:回包不可能来,不必立碑。
func (p *proc) releaseSession(session uint32) {
	p.sessMu.Lock()
	delete(p.sessions, session)
	p.sessMu.Unlock()
}

func (p *proc) retReply(session uint32, val any, err error) {
	p.sessMu.Lock()
	ch, ok := p.sessions[session]
	if ok {
		delete(p.sessions, session)
	}
	p.sessMu.Unlock()
	switch {
	case !ok:
		Logger.Printf("[resp] pid handle=%d 迟到/重复回包，丢弃: session=%d", p.handle, session)
	case ch == nil:
		Logger.Printf("[resp] pid handle=%d 迟到回包命中墓碑，销毁: session=%d", p.handle, session)
	default:
		ch <- Result{Val: val, Err: err}
	}
}

func (p *proc) wakeupCalls() {
	p.sessMu.Lock()
	pending := p.sessions
	p.sessions = map[uint32]chan Result{}
	p.sessMu.Unlock()
	for _, ch := range pending {
		if ch != nil {
			ch <- Result{Err: ErrNoService}
		}
	}
}

func logRecovered(p *proc, r any, during string) {
	Logger.Printf("[panic] pid handle=%d %s业务 panic: %v", p.handle, during, r)
}
