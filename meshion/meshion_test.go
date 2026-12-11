package meshion

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

type echo struct {
	ActorBase
	released chan struct{}
}

func (a *echo) OnInit() error { return nil }

func (a *echo) OnMessage(msg *Message) {
	msg.Ret(msg.Msg, nil)
}

func (a *echo) OnRelease() error { close(a.released); return nil }

type badInit struct {
	ActorBase
	err error
}

func (a *badInit) OnInit() error {
	if a.err != nil {
		return a.err
	}
	panic("init boom")
}

type selfish struct {
	ActorBase
	selfAtInit Handle
}

func (a *selfish) OnInit() error {
	a.selfAtInit = a.Self()
	return nil
}

func TestBindBeforeInit(t *testing.T) {
	a := &selfish{}
	h, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(h)
	if a.selfAtInit != h {
		t.Fatalf("Init 里 Self() = %d, want %d（bind 应先于 Init）", a.selfAtInit, h)
	}
}

type boomActor struct {
	ActorBase
}

func (a *boomActor) OnInit() error          { return nil }
func (a *boomActor) OnMessage(msg *Message) { panic("dispatch boom") }

// 50ms 超时在上:代答失效则拿到 ErrTimeout,可判别。
func TestDispatchPanicReply(t *testing.T) {
	h, err := New(&boomActor{})
	if err != nil {
		t.Fatal(err)
	}
	defer Kill(h)
	if _, err := Call(h, "x", 0); err != ErrCallFailed {
		t.Fatalf("panic 代答 = %v, want ErrCallFailed", err)
	}
	if err := Send(h, "x"); err != nil {
		t.Fatal(err)
	}
}

func TestNewSendCall(t *testing.T) {
	e := &echo{released: make(chan struct{})}

	h, err := New(e)
	if err != nil {
		t.Fatal(err)
	}
	if err := Send(h, "x"); err != nil {
		t.Fatal(err)
	}
	val, err := Call(h, "hi", 0)
	if err != nil || val != "hi" {
		t.Fatalf("Call = (%v, %v)", val, err)
	}
	Kill(h)
	if err := Send(h, "x"); err != ErrNoService {
		t.Fatalf("Kill 后 Send = %v, want ErrNoService(handle 已出表)", err)
	}
}

func TestGracefulShutdown(t *testing.T) {
	defer retired.Store(false) // 表退休了,后面的用例还要 New
	e := &echo{released: make(chan struct{})}
	if _, err := New(e); err != nil {
		t.Fatal(err)
	}
	retireAll()
	waitHandlesEmpty()
	select {
	case <-e.released:
	default:
		t.Fatal("表空后 Release 应已跑完")
	}
	if bindHandle(0xdead, &proc{}) { // 锁内那道门:退休后不再入表
		t.Fatal("退休后 bind 应拒绝入表")
	}
	if h, err := New(&echo{released: make(chan struct{})}); err != ErrClosed || h != 0 {
		t.Fatalf("退休后 New = (%d, %v), want (0, ErrClosed)", h, err)
	}
}

// gatedRelease 退出时长由门控制,不赌时长比例。
type gatedRelease struct {
	ActorBase
	released chan struct{}
	gate     chan struct{}
}

func (a *gatedRelease) OnInit() error { return nil }
func (a *gatedRelease) OnRelease() error {
	<-a.gate
	close(a.released)
	return nil
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestWaitHandlesEmptyLogs(t *testing.T) {
	defer retired.Store(false) // 表退休了,后面的用例还要 New
	a := &gatedRelease{released: make(chan struct{}), gate: make(chan struct{})}
	if _, err := New(a); err != nil {
		t.Fatal(err)
	}
	var buf syncBuf
	Logger.SetOutput(&buf)
	defer Logger.SetOutput(os.Stderr)

	done := make(chan struct{})
	go func() {
		defer close(done)
		retireAll()
		waitHandlesEmpty()
	}()

	deadline := time.After(10 * time.Second)
	for !strings.Contains(buf.String(), "等待退出") {
		select {
		case <-deadline:
			t.Fatalf("门未开表非空,轮询 log 必然出现:\n%s", buf.String())
		case <-time.After(5 * time.Millisecond):
		}
	}
	close(a.gate)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("放行后 waitHandlesEmpty 应返回(表已空)")
	}
	select {
	case <-a.released:
	default:
		t.Fatal("表空后 Release 应已跑完")
	}
}

func TestMain(m *testing.M) {
	Start(nil, nil)
	go func() { os.Exit(m.Run()) }()
	Run()
}

func TestForkRecoversPanic(t *testing.T) {
	done := make(chan struct{})
	Fork(func() {
		defer close(done)
		panic("boom")
	})
	<-done
}

func TestAllocHandleSkipsZero(t *testing.T) {
	nextHandle.Store(0xFFFFFFFF)
	if h := allocHandle(); h == 0 {
		t.Fatal("回绕后不应分出 Handle 0")
	}
}

func TestNewBeforeStart(t *testing.T) {
	running.Store(false)
	defer running.Store(true)
	if h, err := New(&echo{released: make(chan struct{})}); err != ErrClosed || h != 0 {
		t.Fatalf("Start 前 New = (%d, %v), want (0, ErrClosed)", h, err)
	}
}

func TestNewInitErr(t *testing.T) {
	before := len(procs())
	boom := errors.New("boom")
	h, err := New(&badInit{err: boom})
	if err != boom || h != 0 {
		t.Fatalf("New = (%d, %v), want (0, boom)", h, err)
	}
	after := len(procs())
	if after != before {
		t.Fatalf("Init 失败后应出表,表残留 %d 项", after-before)
	}
}

func TestAliasRules(t *testing.T) {
	a := &echo{released: make(chan struct{})}
	h, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	if err := Alias(h, "one"); err != nil {
		t.Fatal(err)
	}
	if err := Alias(h, "two"); err == nil {
		t.Fatal("同一 actor 二次绑名应拒")
	}
	if err := Alias(h, ""); err == nil {
		t.Fatal("空名应拒")
	}
	h2, err := New(&echo{released: make(chan struct{})})
	if err != nil {
		t.Fatal(err)
	}
	if err := Alias(h2, "one"); err == nil {
		t.Fatal("占用中的名字应拒")
	}

	Kill(h)
	select {
	case <-a.released:
	case <-time.After(time.Second):
		t.Fatal("Kill 后 Release 未跑")
	}
	// released ≠ 出表（onExit 先、unbind 后）,轮询等名字释放
	deadline := time.After(time.Second)
	for {
		if _, ok := Query("one"); !ok {
			break
		}
		select {
		case <-deadline:
			t.Fatal("Kill 后名字应随退出释放")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := Alias(h2, "one"); err != nil {
		t.Fatalf("释放后的名字应可绑定: %v", err)
	}
	Kill(h2)
}

func TestNewPanic(t *testing.T) {
	h, err := New(&badInit{})
	if err != ErrNewPanic || h != 0 {
		t.Fatalf("New = (%d, %v), want (0, ErrNewPanic)", h, err)
	}
}

func TestStartCfg(t *testing.T) {
	defer setwatchmark(1024)
	Start(map[string]any{"mq_watchmark": 2048}, nil)
	if mqwatchmark != 2048 {
		t.Fatalf("mqwatchmark = %d, want 2048", mqwatchmark)
	}
}

// 判级输入是取走前的长度。
func TestWatchmarkLevels(t *testing.T) {
	defer setwatchmark(1024)
	m := newMq()
	for i := 0; i < 5000; i++ {
		if err := m.push(&Message{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, lv := m.tryPop(); lv != 5000 {
		t.Fatalf("第一级 = %d, want 5000", lv)
	}
	if _, lv := m.tryPop(); lv != 0 {
		t.Fatalf("第二级应为 0 got %d", lv)
	}
	for {
		msg, _ := m.tryPop()
		if msg == nil {
			break
		}
	}
	if m.watch != mqwatchmark {
		t.Fatal("drain 清空后水位线应复位")
	}
}

func TestMqArrayReuse(t *testing.T) {
	defer setwatchmark(1024)
	m := newMq()
	for i := 0; i < 100; i++ {
		m.push(&Message{})
	}
	c := cap(m.q)
	for {
		if msg, _ := m.tryPop(); msg == nil {
			break
		}
	}
	if cap(m.q) != c || m.head != 0 {
		t.Fatalf("清空应归零复用: cap %d→%d head=%d", c, cap(m.q), m.head)
	}
	for i := 0; i < 100; i++ {
		m.push(&Message{})
	}
	if cap(m.q) != c {
		t.Fatalf("再填不应扩容: cap %d → %d", c, cap(m.q))
	}
}

func TestMqShrinkAfterBloat(t *testing.T) {
	defer setwatchmark(1024)
	m := newMq()
	for i := 0; i < 5000; i++ {
		m.push(&Message{})
	}
	for {
		if msg, _ := m.tryPop(); msg == nil {
			break
		}
	}
	if cap(m.q) > mqwatchmark {
		t.Fatalf("膨胀后清空应释放数组, cap = %d", cap(m.q))
	}
}

func TestEndlessAging(t *testing.T) {
	p := &proc{handle: 7}
	ps := []*proc{p}
	old := int64(time.Since(processStart) - 2*monitorInterval)

	p.monMsg.Store(&Message{Msg: SigExit})
	p.monStart.Store(old)
	due, rep := checkEndless(ps, nil)
	if len(due) != 1 {
		t.Fatalf("卡龄超窗应报, due = %v", due)
	}
	if due, rep = checkEndless(ps, rep); len(due) != 0 {
		t.Fatalf("同一条恰报一次, due = %v", due)
	}
	p.monMsg.Store(&Message{Msg: SigExit})
	p.monStart.Store(old)
	if due, rep = checkEndless(ps, rep); len(due) != 1 {
		t.Fatalf("新消息同卡龄应再报, due = %v", due)
	}
	p.monStart.Store(int64(time.Since(processStart)))
	if due, rep = checkEndless(ps, rep); len(due) != 0 {
		t.Fatalf("未超窗不应报, due = %v", due)
	}
	p.monMsg.Store(nil)
	if due, rep = checkEndless(ps, rep); len(due) != 0 || len(rep) != 0 {
		t.Fatalf("不卡时 dedup 状态应释放, due = %v, rep = %v", due, rep)
	}
}

type stuck struct {
	ActorBase
	d time.Duration
}

func (a *stuck) OnInit() error          { return nil }
func (a *stuck) OnMessage(msg *Message) { time.Sleep(a.d) }

type spin struct{ ActorBase }

func (a *spin) OnInit() error          { return nil }
func (a *spin) OnMessage(msg *Message) { msg.Ret(nil, nil) }

// deadlock 两个互指即双向卡死,mq 为空:队列长度判据抓不到。
type deadlock struct {
	ActorBase
	peer string
}

func (a *deadlock) OnInit() error { return nil }
func (a *deadlock) OnMessage(msg *Message) {
	h, ok := Query(a.peer)
	if !ok {
		return
	}
	Call(h, "ping", 0)
}

// 报告年龄 ∈ [5s, 10s),故等 12s 保证已报。
// 须排在本包所有测试之后:故意留下永不退出的死锁者,等表空的用例会永卡。
func TestEndlessReport(t *testing.T) {
	if testing.Short() {
		t.Skip("跨 3 个观察窗口,约 17s")
	}
	var buf syncBuf
	Logger.SetOutput(&buf)
	defer Logger.SetOutput(os.Stderr)

	newActor := func(a Actor) Handle {
		t.Helper()
		h, err := New(a)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	hStuck := newActor(&stuck{d: time.Minute})
	hIdle := newActor(&spin{})
	hSpin := newActor(&spin{})
	// 固定名在 -count>1 第二轮会撞名
	suffix := time.Now().UnixNano()
	nameA := fmt.Sprintf("endless:a-%d", suffix)
	nameB := fmt.Sprintf("endless:b-%d", suffix)
	hA := newActor(&deadlock{peer: nameB})
	hB := newActor(&deadlock{peer: nameA})
	if err := Alias(hA, nameA); err != nil {
		t.Fatal(err)
	}
	if err := Alias(hB, nameB); err != nil {
		t.Fatal(err)
	}

	Send(hStuck, "block")
	Send(hA, "go")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 300; i++ {
			Send(hSpin, i)
			time.Sleep(20 * time.Millisecond)
		}
	}()

	time.Sleep(12 * time.Second)
	first := buf.String()
	for _, c := range []struct {
		name string
		h    Handle
		want int
	}{
		{"卡死的", hStuck, 1},
		{"死锁的 A", hA, 1},
		{"死锁的 B", hB, 1},
		{"推进中的", hSpin, 0},
		{"空闲的", hIdle, 0},
	} {
		if got := countEndless(first, c.h); got != c.want {
			t.Errorf("%s handle=%d 报了 %d 次, want %d\n%s", c.name, c.h, got, c.want, first)
		}
	}

	time.Sleep(5 * time.Second)
	for _, h := range []Handle{hStuck, hA, hB} {
		if got := countEndless(buf.String(), h); got != 1 {
			t.Errorf("handle=%d 同一条消息报了 %d 次, want 1(恰一次)", h, got)
		}
	}
	<-done
}

func countEndless(out string, h Handle) int {
	n := 0
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "[endless]") && strings.Contains(line, fmt.Sprintf("handle=%d ", h)) {
			n++
		}
	}
	return n
}
