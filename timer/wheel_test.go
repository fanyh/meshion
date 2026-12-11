package timer

import (
	"fmt"
	"math"
	"slices"
	"testing"
	"time"
	"unsafe"
)

const tick = 10 * time.Millisecond

type wheelT struct {
	w    *Wheel
	tick time.Duration
	now  uint64
	peak uint64
	got  []int
}

func newWheelT(tick time.Duration) *wheelT {
	return &wheelT{w: NewWheel(tick), tick: tick}
}

func (a *wheelT) After(d uint64, id int) { a.At(a.now+d, id) }

func (a *wheelT) At(t uint64, id int) bool {
	return a.arm(t, func() { a.got = append(a.got, id) })
}

func (a *wheelT) arm(t uint64, fn func()) bool {
	if t > uint64(math.MaxInt64)/uint64(a.tick) {
		return false
	}
	return a.w.Timeout(time.Duration(t)*a.tick, fn)
}

func (a *wheelT) Every(d uint64, id int) {
	var fn func()
	fn = func() {
		a.got = append(a.got, id)
		a.arm(a.peak+d, fn)
	}
	a.arm(a.now+d, fn)
}

func (a *wheelT) Remove(int) bool { return false }

func (a *wheelT) Update(now uint64) []int {
	a.now = now
	a.peak = max(a.peak, now)
	a.got = a.got[:0]
	a.w.Update(time.Duration(now) * a.tick)
	return a.got
}

func (a *wheelT) Len() int { return a.w.Len() }

func (a *wheelT) check() error { return a.w.check() }

func TestModelWheel(t *testing.T) {
	for _, tc := range []struct {
		name string
		tick time.Duration
	}{{"1µs", time.Microsecond}, {"1ms", time.Millisecond}, {"10ms", 10 * time.Millisecond}, {"1s", time.Second}} {
		t.Run(tc.name, func(t *testing.T) {
			for seed := int64(1); seed <= 8; seed++ {
				model(t, func() timers { return newWheelT(tc.tick) }, false, seed, 1<<23, 1<<15, 1)
			}
		})
	}
}

func (w *Wheel) check() error {
	seen := make([]bool, len(w.nodes))
	inList := 0
	cnts := make([]int, 5)
	now := w.clock
	visit := func(s *wslot, lv int, idx uint32) error {
		last := int32(0)
		for n := s.head; n > 0; {
			if seen[n-1] {
				return fmt.Errorf("节点 %d 重复在链(或成环)", n-1)
			}
			seen[n-1] = true
			if err := placedRight(w.nodes[n-1].expire, now, lv, idx); err != nil {
				return fmt.Errorf("节点 %d: %w", n-1, err)
			}
			inList++
			cnts[lv+1]++
			last, n = n, w.nodes[n-1].next
		}
		if s.tail != last {
			return fmt.Errorf("槽 (%d,%d) 链尾不符: tail=%d,链尾=%d", lv, idx, s.tail, last)
		}
		return nil
	}
	for i := range w.near {
		if err := visit(&w.near[i], -1, uint32(i)); err != nil {
			return err
		}
	}
	for lv := range w.level {
		for i := range w.level[lv] {
			if err := visit(&w.level[lv][i], lv, uint32(i)); err != nil {
				return err
			}
		}
	}
	for i, c := range cnts {
		if int(w.cnt[i]) != c {
			return fmt.Errorf("cnt[%d]=%d,实数 %d", i, w.cnt[i], c)
		}
	}
	if inList != int(w.live) {
		return fmt.Errorf("在链 %d,live=%d", inList, w.live)
	}
	free := 0
	for i := w.free; i > 0; {
		if seen[i-1] {
			return fmt.Errorf("空闲链成环于 %d(或与活节点重叠)", i-1)
		}
		seen[i-1] = true
		free++
		i = w.nodes[i-1].next
	}
	if free != len(w.nodes)-int(w.live) {
		return fmt.Errorf("空闲 %d,应为 %d", free, len(w.nodes)-int(w.live))
	}
	return nil
}

func placedRight(expire, now uint32, lv int, idx uint32) error {
	if lv < 0 {
		if expire|nearMask != now|nearMask || expire&nearMask != idx {
			return fmt.Errorf("近槽 %d: expire=%d now=%d", idx, expire, now)
		}
		return nil
	}
	for j := 0; j <= lv && j < 3; j++ {
		mask := uint32(nearSize<<levelShift) << (levelShift * j)
		same := expire|(mask-1) == now|(mask-1)
		if same != (j == lv) {
			return fmt.Errorf("层 %d 桶 %d: expire=%d now=%d,第 %d 层同块=%v", lv, idx, expire, now, j, same)
		}
	}
	if expire>>(nearShift+lv*levelShift)&levelMask != idx {
		return fmt.Errorf("层 %d 桶 %d: expire=%d 位不符", lv, idx, expire)
	}
	return nil
}

// 定档基准是上次 Update 的时刻:轮停在 500ms,at=600ms 距 100ms,补推进到 510ms 不该发,600ms 才发。
func TestWheelStart(t *testing.T) {
	w := NewWheel(10 * time.Millisecond)
	var got []int
	w.Update(500 * time.Millisecond)
	w.Timeout(600*time.Millisecond, func() { got = append(got, 1) })
	w.Update(510 * time.Millisecond)
	if len(got) != 0 {
		t.Fatalf("只过了 10ms 就发了 %v", got)
	}
	w.Update(599 * time.Millisecond)
	if len(got) != 0 {
		t.Fatalf("早发 %v", got)
	}
	w.Update(600 * time.Millisecond)
	if !slices.Equal(got, []int{1}) || w.Len() != 0 {
		t.Fatalf("got = %v, Len = %d", got, w.Len())
	}
}

func TestWheelCeil(t *testing.T) {
	w := NewWheel(10 * time.Millisecond)
	var got []int
	at := func(i int) func() { return func() { got = append(got, i) } }
	w.Timeout(15*time.Millisecond, at(1))
	w.Timeout(10*time.Millisecond, at(2))
	w.Timeout(-time.Second, at(3))
	w.Timeout(0, at(4))
	w.Timeout(16*time.Millisecond, at(5))
	w.Update(0)
	slices.Sort(got)
	if !slices.Equal(got, []int{3, 4}) {
		t.Fatalf("原地 Update: got = %v", got)
	}
	got = nil
	w.Update(10 * time.Millisecond)
	if !slices.Equal(got, []int{2}) {
		t.Fatalf("10ms: got = %v", got)
	}
	w.Update(15 * time.Millisecond)
	if len(got) != 1 {
		t.Fatalf("15ms 不该发: got = %v", got)
	}
	w.Update(20 * time.Millisecond)
	if !slices.Equal(got, []int{2, 1, 5}) {
		t.Fatalf("20ms: got = %v", got)
	}
}

func TestWheelOrder(t *testing.T) {
	w := NewWheel(10 * time.Millisecond)
	var got []int
	at := func(i int) func() { return func() { got = append(got, i) } }
	w.Timeout(20*time.Millisecond, at(1))
	w.Timeout(20*time.Millisecond, at(2))
	w.Timeout(20*time.Millisecond, at(3))
	w.Timeout(50*time.Millisecond, at(4))
	w.Timeout(10*time.Millisecond, at(5))
	w.Update(time.Second)
	if !slices.Equal(got, []int{5, 1, 2, 3, 4}) {
		t.Fatalf("got = %v", got)
	}
}

func TestWheelBackward(t *testing.T) {
	w := NewWheel(10 * time.Millisecond)
	var got []int
	w.Timeout(10*time.Millisecond, func() { got = append(got, 1) })
	w.Update(100 * time.Millisecond)
	w.Timeout(150*time.Millisecond, func() { got = append(got, 2) })
	w.Timeout(80*time.Millisecond, func() { got = append(got, 3) })
	w.Update(50 * time.Millisecond)
	if !slices.Equal(got, []int{1, 3}) || w.Len() != 1 {
		t.Fatalf("回退: got = %v, Len = %d", got, w.Len())
	}
	w.Update(150 * time.Millisecond)
	if !slices.Equal(got, []int{1, 3, 2}) {
		t.Fatalf("got = %v", got)
	}
}

// 回调里可以 Timeout:新加的最早下次 Update 才出;回调里再 Update 无效,余下的照发。
func TestWheelReentrant(t *testing.T) {
	w := NewWheel(10 * time.Millisecond)
	var now time.Duration
	var order []int
	at := func(i int) func() { return func() { order = append(order, i) } }
	w.Timeout(10*time.Millisecond, func() {
		at(1)()
		w.Timeout(now+20*time.Millisecond, at(3))
		w.Timeout(now, at(4))
		w.Update(now + time.Hour)
	})
	w.Timeout(10*time.Millisecond, at(2))
	now = 10 * time.Millisecond
	w.Update(now)
	slices.Sort(order)
	if !slices.Equal(order, []int{1, 2}) || w.Len() != 2 {
		t.Fatalf("order = %v, Len = %d", order, w.Len())
	}
	w.Update(now)
	slices.Sort(order)
	if !slices.Equal(order, []int{1, 2, 4}) || w.Len() != 1 {
		t.Fatalf("Timeout(now) 应在下次 Update 出: order = %v, Len = %d", order, w.Len())
	}
	now = 20 * time.Millisecond
	w.Update(now)
	if len(order) != 3 {
		t.Fatalf("早发: order = %v", order)
	}
	now = 30 * time.Millisecond
	w.Update(now)
	slices.Sort(order)
	if !slices.Equal(order, []int{1, 2, 3, 4}) || w.Len() != 0 {
		t.Fatalf("order = %v, Len = %d", order, w.Len())
	}
}

// 回调 panic 透传:余下的同批不再调,节点照常回收,轮继续可用。
func TestWheelPanic(t *testing.T) {
	w := NewWheel(10 * time.Millisecond)
	var got []int
	at := func(i int) func() { return func() { got = append(got, i) } }
	w.Timeout(10*time.Millisecond, func() { at(1)(); panic("boom") })
	w.Timeout(10*time.Millisecond, at(2))
	w.Timeout(20*time.Millisecond, at(3))
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("panic 应透传")
			}
		}()
		w.Update(10 * time.Millisecond)
	}()
	if !slices.Equal(got, []int{1}) {
		t.Fatalf("got = %v:同格先入槽先调,panic 后不该再调同批的", got)
	}
	if w.Len() != 1 {
		t.Fatalf("Len = %d,同批剩余节点应回收", w.Len())
	}
	if err := w.check(); err != nil {
		t.Fatal(err)
	}
	w.Update(20 * time.Millisecond)
	if !slices.Equal(got, []int{1, 3}) {
		t.Fatalf("panic 之后轮不可用: got = %v", got)
	}
}

// 零点定在第 1/2/3 层边界与 32 位回绕点前 3000 格:压在边界之上的节点走到边界时整体降解一层,之后各按自己的格数触发。
func TestWheelWrap(t *testing.T) {
	delays := []uint64{1, 100, 255, 256, 2000, 2999, 3000, 5000, 4096, 1 << 14, 1 << 20}
	for _, c := range []struct {
		name string
		edge uint64
	}{{"Level1", 1 << 14}, {"Level2", 1 << 20}, {"Level3", 1 << 26}, {"Wrap", 1 << 32}} {
		t.Run(c.name, func(t *testing.T) {
			w := NewWheel(tick)
			const back = 3000
			w.clock = uint32(c.edge) - back // 零点前 3000 格,第 3000 格跨过边界
			w.base = uint64(w.clock)
			now := time.Duration(w.clock) * tick
			fired := map[uint64]bool{}
			for _, d := range delays {
				w.Timeout(now+time.Duration(d)*tick, func() { fired[d] = true })
			}
			for k := uint64(1); k <= 1<<20; k++ {
				w.Update(now + time.Duration(k)*tick)
				for _, d := range delays {
					if fired[d] != (d <= k) {
						t.Fatalf("走到 %d 格: 定 %d 格的 fired=%v", k, d, fired[d])
					}
				}
				if k%256 != 0 && k != back {
					continue
				}
				if err := w.check(); err != nil {
					t.Fatalf("走到 %d 格: %v", k, err)
				}
			}
		})
	}
}

// 半程边界,以上次 Update 的时刻为基准:恰半程与一整圈之外拒、不占位;差一格收;已过的收、原地 Update 即出。
func TestWheelHalfRange(t *testing.T) {
	w := NewWheel(time.Millisecond)
	w.Update(0)
	if w.Timeout(time.Duration(1<<31)*time.Millisecond, func() {}) || w.Len() != 0 {
		t.Fatal("恰半程应拒、不占位")
	}
	if w.Timeout(time.Duration(1<<32+5)*time.Millisecond, func() {}) || w.Len() != 0 {
		t.Fatal("一整圈之外应拒(只靠 int32 回绕比较的实现在这里会误收)")
	}
	if !w.Timeout(time.Duration(1<<31-1)*time.Millisecond, func() {}) || w.Len() != 1 {
		t.Fatal("距半程差一格应收")
	}
	if !w.Timeout(-time.Millisecond, func() {}) || w.Len() != 2 {
		t.Fatal("已过的应收,下次 Update 即调")
	}
	w.Update(0)
	if w.Len() != 1 {
		t.Fatalf("原地 Update 后 Len = %d", w.Len())
	}
}

func TestWheelNewPanics(t *testing.T) {
	for _, d := range []time.Duration{0, -1} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("NewWheel(%v) 应 panic", d)
				}
			}()
			NewWheel(d)
		}()
	}
}

func TestWheelNoAlloc(t *testing.T) {
	w := NewWheel(tick)
	fn := func() {}
	var at time.Duration
	if n := testing.AllocsPerRun(1000, func() {
		at += tick
		w.Timeout(at, fn)
		w.Update(at)
	}); n != 0 {
		t.Fatalf("Wheel 每次 %v 次分配", n)
	}
}

func TestWheelSize(t *testing.T) {
	var w Wheel
	t.Logf("Wheel: %d B;每个节点 %d B", unsafe.Sizeof(w), unsafe.Sizeof(wnode{}))
}

// 负时刻按 0 算,不污染 base(uint64(-1) 会把轴推到天边)。
func TestWheelNegativeNow(t *testing.T) {
	w := NewWheel(time.Millisecond)
	w.Update(5 * time.Millisecond)
	w.Update(-time.Millisecond)
	if w.base != 5 {
		t.Fatalf("base = %d,负时刻不该动它", w.base)
	}
	n := 0
	if !w.Timeout(8*time.Millisecond, func() { n++ }) {
		t.Fatal("负时刻之后 Timeout 应照常收")
	}
	w.Update(8 * time.Millisecond)
	if n != 1 {
		t.Fatalf("n = %d", n)
	}
}

// 相邻两次 Update 的间隔达半程以上:中间没有事件也不能丢掉轮上的节点。
func TestWheelBigGap(t *testing.T) {
	for _, gap := range []uint64{1<<31 - 1, 1 << 31, 1<<32 - 1, 1 << 32, 3<<31 + 7} {
		w := NewWheel(time.Millisecond)
		w.Update(10 * time.Millisecond)
		n := 0
		w.Timeout(20*time.Millisecond, func() { n++ })
		w.Timeout(time.Duration(10+1<<31-1)*time.Millisecond, func() { n += 10 })
		w.Update(time.Duration(10+gap) * time.Millisecond)
		if n != 11 || w.Len() != 0 {
			t.Fatalf("gap=%d: n = %d, Len = %d", gap, n, w.Len())
		}
		if w.clock != uint32(w.base) {
			t.Fatalf("gap=%d: clock %d 与 base %d 失同步", gap, w.clock, w.base)
		}
	}
}
