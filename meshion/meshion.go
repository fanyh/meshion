// Package meshion 是 actor 框架内核:无界 mq 串行调度 + 入站 call 账回包。框架状态是包级全局。
package meshion

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var Logger = log.New(os.Stderr, "[meshion]", log.LstdFlags|log.Lmsgprefix|log.Lshortfile)

var (
	exit        = make(chan struct{})
	exitOnce    sync.Once
	monitorOnce sync.Once
	running     atomic.Bool // New 的快速门,权威门是 retired
)

// Start 配置值类型错 panic:启动期误配当场死优于静默走默认。
func Start(cfg map[string]any, boot Actor) error {
	if v, ok := cfg["mq_watchmark"]; ok {
		if n, ok := v.(int); ok {
			setwatchmark(n)
		} else {
			panic(fmt.Sprintf("[meshion][cfg] mq_watchmark 须为 int, 得到 %T", v))
		}
	}
	running.Store(true)
	monitorOnce.Do(func() {
		go monitorLoop()
	})
	if boot == nil {
		return nil
	}
	_, err := New(boot)
	return err
}

// New 同一实例不可 New 两次;OnInit 失败时 OnRelease 也跑,须能处理半初始化状态。
func New(a Actor) (Handle, error) {
	if !running.Load() {
		Logger.Printf("[new] Start 之前或收尾之后,放弃创建 %T", a)
		return 0, ErrClosed
	}
	p, err := newProc(a)
	if err != nil {
		return 0, err
	}
	go p.loop()
	return p.handle, nil
}

// Send/Call 匿名投递(Src=0),给无身份 goroutine 用;actor 内部走 ActorBase 实名版。
func Send(target any, msg any) error {
	return send(0, target, msg)
}

func Call(target any, msg any, timeout time.Duration) (any, error) {
	return call(0, target, msg, timeout)
}

// SendSignal 同步直调 OnSignal,须轻快返回。
func SendSignal(target any, sig Signal) {
	dst := resolve(target)
	if dst == nil {
		return
	}
	dst.single(newMessage(0, dst.handle, sig, 0))
}

func Kill(target any) {
	if p := resolve(target); p != nil {
		p.m.exit()
	}
}

func Close() { exitOnce.Do(func() { close(exit) }) }

func Fork(f func()) {
	go func() {
		defer func() {
			if r := recover(); r != nil {
				Logger.Printf("[panic] Fork 内 func panic: %v", r)
			}
		}()
		f()
	}()
}

func Run() {
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM)
	select {
	case <-sig:
	case <-exit:
	}
	exitOnce.Do(func() { close(exit) })
	running.Store(false)
	retireAll()
	waitHandlesEmpty()
}

func send(source Handle, target any, msg any) error {
	dst := resolve(target)
	if dst == nil {
		return ErrNoService
	}
	return dst.push(source, msg, 0)
}

func call(source Handle, target any, msg any, timeout time.Duration) (any, error) {
	dst := resolve(target)
	if dst == nil {
		return nil, ErrNoService
	}
	session, ch := dst.allocSession()
	if err := dst.push(source, msg, session); err != nil {
		dst.releaseSession(session)
		return nil, err
	}
	if timeout <= 0 {
		r := <-ch
		return r.Val, r.Err
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case r := <-ch:
		return r.Val, r.Err
	case <-timer.C:
		dst.dropSession(session, ch)
		return nil, ErrTimeout
	}
}
