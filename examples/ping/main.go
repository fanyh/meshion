// 最小 demo:Start → boot.Init 装配 → 定时投递 → Close+Run 优雅退出。
package main

import (
	"fmt"
	"log"
	"time"

	"github.com/fanyh/meshion/meshion"
)

type boot struct {
	meshion.ActorBase
}

func (b *boot) OnInit() error {
	pid, err := meshion.New(&pong{})
	if err != nil {
		return err
	}

	_ = b.Send(pid, "fire-and-forget")

	val, err := b.Call(pid, "hi", time.Second)
	fmt.Printf("[boot] call = (%v, %v)\n", val, err)

	time.AfterFunc(100*time.Millisecond, func() { _ = meshion.Send(pid, tick{}) })
	return nil
}

type tick struct{}

type pong struct {
	meshion.ActorBase

	ticks int
}

func (a *pong) OnInit() error {
	fmt.Printf("[pong] up, handle=%d\n", a.Self())
	return nil
}

func (a *pong) OnMessage(msg *meshion.Message) {
	switch v := msg.Msg.(type) {
	case string:
		msg.Ret("pong:"+v, nil)
		fmt.Printf("[pong] got %q from=%d\n", v, msg.Src)
	case tick:
		a.ticks++
		fmt.Printf("[pong] tick %d\n", a.ticks)
		if a.ticks == 3 {
			meshion.Close()
			return
		}
		time.AfterFunc(100*time.Millisecond, func() { _ = a.Send(a.Self(), tick{}) })
	case meshion.Signal:
		fmt.Printf("[pong] signal %d\n", v)
	}
}

func (a *pong) OnRelease() error { fmt.Println("[pong] release"); return nil }

func main() {
	if err := meshion.Start(nil, &boot{}); err != nil {
		log.Fatalf("[main] start: %v", err)
	}
	meshion.Run()
}
