package meshion

import (
	"sync"
	"testing"
	"time"
)

func collect(t *testing.T, g *RequestGroup, timeout time.Duration) map[int]Result {
	t.Helper()
	var mu sync.Mutex
	got := map[int]Result{}
	for i, r := range g.Select(timeout) {
		mu.Lock()
		got[i] = r
		mu.Unlock()
	}
	return got
}

func TestRequestAllDelivered(t *testing.T) {
	a := &tallyActor{}
	h, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(h)
	g := Request(RequestItem{h, "a"}, RequestItem{h, "b"})
	got := collect(t, g, time.Second)
	if len(got) != 2 {
		t.Fatalf("交付 %d 条, want 2", len(got))
	}
	if got[0].Val != "a" || got[1].Val != "b" {
		t.Fatalf("位置错位: [0]=%v [1]=%v", got[0].Val, got[1].Val)
	}
	if err := g.Err(); err != nil {
		t.Fatalf("完整迭代后 Err() = %v, want nil", err)
	}
}

func TestRequestAsCompleted(t *testing.T) {
	fast := &tallyActor{}
	slow := &gatedEcho{}
	hf, err := New(fast)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(hf)
	hs, err := New(slow)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(hs)

	g := Request(RequestItem{hs, "slow"}, RequestItem{hf, "fast"})
	done := make(chan int, 2)
	go func() {
		for i := range g.Select(time.Second) {
			done <- i
		}
	}()
	if i := <-done; i != 1 {
		t.Fatalf("先交付成员 %d, want 1（完成序而非构造序）", i)
	}
	close(slow.gate)
	if i := <-done; i != 0 {
		t.Fatalf("后交付成员 %d, want 0", i)
	}
	if err := g.Err(); err != nil {
		t.Fatalf("Err() = %v, want nil", err)
	}
}

func TestRequestTimeout(t *testing.T) {
	fast := &tallyActor{}
	slow := &gatedEcho{}
	hf, err := New(fast)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(hf)
	hs, err := New(slow)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(hs)

	g := Request(RequestItem{hs, "slow"}, RequestItem{hf, "fast"})
	got := collect(t, g, 80*time.Millisecond)
	if len(got) != 2 {
		t.Fatalf("交付 %d 条, want 2（每个成员恰好一条）", len(got))
	}
	if got[1].Err != nil || got[1].Val != "fast" || got[0].Err != ErrTimeout {
		t.Fatalf("fast=(%v,%v) slow=%v, want fast 回包/slow ErrTimeout", got[1].Val, got[1].Err, got[0].Err)
	}
	if err := g.Err(); err != ErrTimeout {
		t.Fatalf("Err() = %v, want ErrTimeout", err)
	}
	close(slow.gate)
	time.Sleep(50 * time.Millisecond)
	if err := g.Err(); err != ErrTimeout {
		t.Fatalf("迟到回包改写了 Err() = %v", err)
	}
}

func TestRequestNearDeadlineDelivered(t *testing.T) {
	slow := &gatedEcho{}
	hs, err := New(slow)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(hs)
	go func() {
		time.Sleep(30 * time.Millisecond)
		close(slow.gate)
	}()
	g := Request(RequestItem{hs, "x"})
	got := collect(t, g, time.Second)
	if len(got) != 1 || got[0].Val != "x" || got[0].Err != nil {
		t.Fatalf("交付 %v, want [x]", got)
	}
	if err := g.Err(); err != nil {
		t.Fatalf("踩线完成被误判: Err() = %v", err)
	}
}

func TestRequestBreakCleanup(t *testing.T) {
	fast := &tallyActor{}
	slow := &gatedEcho{}
	hf, err := New(fast)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(hf)
	hs, err := New(slow)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(hs)

	g := Request(RequestItem{hs, "slow"}, RequestItem{hf, "fast"})
	n := 0
	for range g.Select(time.Second) {
		n++
		break
	}
	if n != 1 {
		t.Fatalf("break 前交付 %d 条, want 1", n)
	}
	if err := g.Err(); err != nil {
		t.Fatalf("break 后 Err() = %v, want nil", err)
	}
	close(slow.gate)
	time.Sleep(50 * time.Millisecond)
	if served := fast.served.Load(); served != 1 {
		t.Fatalf("fast 被重复投递 %d 次", served)
	}
}

func TestRequestEmptyAndNegativeBudget(t *testing.T) {
	g := Request()
	if got := collect(t, g, time.Second); len(got) != 0 {
		t.Fatalf("空组交付 %d 条", len(got))
	}
	if err := g.Err(); err != nil {
		t.Fatalf("空组 Err() = %v, want nil", err)
	}

	g2 := Request(RequestItem{Handle(9999), "ghost"})
	if got := collect(t, g2, -time.Second); len(got) != 1 || got[0].Err != ErrNoService {
		t.Fatalf("负预算交付 %v, want 1 条 ErrNoService", got)
	}
	if err := g2.Err(); err != nil {
		t.Fatalf("负预算 Err() = %v, want nil", err)
	}
}

// timeout=0 误武装 timer 时 ErrTimeout 会抢在 Kill 前交付。
func TestRequestUnlimitedSettledByDeath(t *testing.T) {
	hm, err := New(&mute{})
	if err != nil {
		t.Fatal(err)
	}
	hf, err := New(&tallyActor{})
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(hf)

	g := Request(RequestItem{hm, "x"}, RequestItem{hf, "fast"})
	res := make(chan map[int]Result, 1)
	go func() {
		got := map[int]Result{}
		for i, r := range g.Select(0) {
			got[i] = r
		}
		res <- got
	}()
	time.Sleep(50 * time.Millisecond)
	Kill(hm)
	select {
	case got := <-res:
		if got[0].Err != ErrNoService {
			t.Fatalf("死亡清算成员 = (%v,%v), want ErrNoService", got[0].Val, got[0].Err)
		}
		if got[1].Err != nil || got[1].Val != "fast" {
			t.Fatalf("常态成员 = (%v,%v), want fast/nil", got[1].Val, got[1].Err)
		}
		if err := g.Err(); err != nil {
			t.Fatalf("Err() = %v, want nil（无限时组无超时出口）", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("死亡清算未解除无限时组等待")
	}
}

func TestRequestUnreachableAsResult(t *testing.T) {
	a := &tallyActor{}
	h, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(h)
	g := Request(RequestItem{Handle(9999), "ghost"}, RequestItem{h, "real"})
	got := collect(t, g, time.Second)
	if len(got) != 2 {
		t.Fatalf("交付 %d 条, want 2", len(got))
	}
	if got[1].Err != nil || got[1].Val != "real" {
		t.Fatalf("可达成员 = (%v,%v)", got[1].Val, got[1].Err)
	}
	if got[0].Err != ErrNoService {
		t.Fatalf("不可达成员 err = %v, want ErrNoService", got[0].Err)
	}
	if err := g.Err(); err != nil {
		t.Fatalf("Err() = %v, want nil（单条失败已作为结果交付）", err)
	}
}

func TestRequestConstructOnly(t *testing.T) {
	a := &tallyActor{}
	h, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(h)
	_ = Request(RequestItem{h, "x"}, RequestItem{h, "y"})
	time.Sleep(50 * time.Millisecond)
	if n := a.served.Load(); n != 0 {
		t.Fatalf("未 Select 却投递了 %d 条消息", n)
	}
}

func TestRequestSelectIsOneShot(t *testing.T) {
	a := &tallyActor{}
	h, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(h)
	g := Request(RequestItem{h, "x"})
	if got := collect(t, g, time.Second); len(got) != 1 || got[0].Val != "x" {
		t.Fatalf("首次交付 %v", got)
	}
	if got := collect(t, g, time.Second); len(got) != 0 {
		t.Fatalf("第二次 Select 仍产出 %v", got)
	}
	if n := a.served.Load(); n != 1 {
		t.Fatalf("投递 %d 次, want 1", n)
	}
}

func TestRequestTimeoutBreakStopsFlush(t *testing.T) {
	h, err := New(&mute{})
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(h)
	g := Request(RequestItem{h, "a"}, RequestItem{h, "b"})
	count := 0
	for range g.Select(20 * time.Millisecond) {
		count++
		break
	}
	if count != 1 {
		t.Fatalf("break 后仍交付 %d 条", count)
	}
	if g.Err() != ErrTimeout {
		t.Fatalf("Err() = %v, want ErrTimeout", g.Err())
	}
}

func TestRequestUnlimited(t *testing.T) {
	slow := &gatedEcho{}
	hs, err := New(slow)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(hs)
	go func() {
		time.Sleep(50 * time.Millisecond)
		close(slow.gate)
	}()
	g := Request(RequestItem{hs, "x"})
	got := collect(t, g, 0)
	if len(got) != 1 || got[0].Val != "x" {
		t.Fatalf("不限时交付 %v", got)
	}
}

// 防死锁:deadline 必须走 runtime timer;若回调投自己的 mq,而 mq 正被本次等待占着,即永久死锁。
type inDomainSelect struct {
	ActorBase
	mute Handle
	res  chan error
}

func (a *inDomainSelect) OnInit() error { return nil }
func (a *inDomainSelect) OnMessage(m *Message) {
	if m.Msg != "go" {
		return
	}
	g := a.Request(RequestItem{a.mute, "x"})
	for range g.Select(100 * time.Millisecond) {
	}
	a.res <- g.Err()
}

func TestRequestSelectInsideActorDomain(t *testing.T) {
	hm, err := New(&mute{})
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(hm)
	a := &inDomainSelect{mute: hm, res: make(chan error, 1)}
	ha, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(ha)
	Send(ha, "go")
	select {
	case err := <-a.res:
		if err != ErrTimeout {
			t.Fatalf("域内 Select 超时 = %v, want ErrTimeout", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("域内 Select 未被超时唤醒：疑似 deadline 未走 runtime timer（死锁）")
	}
}
