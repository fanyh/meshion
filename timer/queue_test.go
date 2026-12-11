package timer

import (
	"fmt"
	"math/bits"
	"math/rand"
	"slices"
	"testing"
	"unsafe"
)

type timers interface {
	After(d uint64, id int)
	At(t uint64, id int) bool
	Every(d uint64, id int)
	Remove(id int) bool
	Update(now uint64) []int
	Len() int
	check() error
}

type queueT struct {
	q   *Queue
	now uint64
	at  map[int]uint64
	per map[int]uint64
}

func newQueueT(slots ...int) *queueT {
	return &queueT{q: NewQueue(0, slots...), at: map[int]uint64{}, per: map[int]uint64{}}
}

func (a *queueT) After(d uint64, id int) { a.At(a.now+d, id) }

func (a *queueT) At(t uint64, id int) bool {
	if !a.q.Add(t, uint64(id)) {
		panic(fmt.Sprintf("模型只发量程内的定时: Add(%d) 被拒,now=%d", t, a.q.now))
	}
	a.at[id] = t
	return true
}

func (a *queueT) Every(d uint64, id int) { a.per[id] = d; a.After(d, id) }

func (a *queueT) Remove(id int) bool { return a.q.Remove(a.at[id], uint64(id)) }

func (a *queueT) Update(now uint64) []int {
	a.now = now
	out := a.q.Update(now)
	got := make([]int, len(out))
	for i, k := range out {
		got[i] = int(k)
		if d := a.per[int(k)]; d > 0 {
			a.At(a.q.now+d, int(k)) // 遍历返回切片的同时续期;从队列的时刻起算,回退的 now 不算
		}
	}
	return got
}

func (a *queueT) Len() int     { return a.q.Len() }
func (a *queueT) check() error { return a.q.check() }

type ment struct {
	when, period uint64
	id           int
}

func hpush(h []ment, e ment) []ment {
	h = append(h, e)
	for i := len(h) - 1; i > 0 && h[(i-1)/2].when > h[i].when; i = (i - 1) / 2 {
		h[(i-1)/2], h[i] = h[i], h[(i-1)/2]
	}
	return h
}

func hpop(h []ment) []ment {
	n := len(h) - 1
	h[0], h = h[n], h[:n]
	for i := 0; ; {
		c := 2*i + 1
		if c >= n {
			return h
		}
		if c+1 < n && h[c+1].when < h[c].when {
			c++
		}
		if h[i].when <= h[c].when {
			return h
		}
		h[i], h[c] = h[c], h[i]
		i = c
	}
}

// span 定延时分布,big 是大跳基数;far > 0 时随机混入半程边界与一整圈之外的 at(Wheel 拒收,登记为死项)。
func model(t *testing.T, newT func() timers, removable bool, seed int64, span, big, far uint64) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	tm := newT()
	var h []ment
	var dead, mark []bool
	var marked, stale []int
	n, nper, next := 0, 0, 0 // n:活着的定时数;nper 封顶——周期 1~9 格,每次 Update 都会重入,不封顶则发放量压过一切
	var now, peak uint64
	half := span / 2
	for op := 0; op < 60000; op++ {
		switch r := rng.Intn(100); {
		case r < 50:
			var d, when, period uint64
			after := true
			switch k := rng.Intn(12); {
			case k < 5:
				d = uint64(rng.Intn(min(40, int(span))))
				when = now + d
			case k < 7:
				after = false
				when = uint64(rng.Intn(min(40, int(span))))
			case k == 7 && nper < 4:
				period = uint64(1 + rng.Intn(9))
				d, when = period, now+period
			case k < 10:
				if half > 64 {
					shift := uint64(6 + rng.Intn(bits.Len64(half)-6))
					d = 1<<shift + uint64(rng.Intn(int(1<<shift)))
				} else {
					d = uint64(rng.Intn(int(half)))
				}
				when = now + d
			case far > 0 && k == 11:
				after = false
				switch rng.Intn(4) {
				case 0:
					when = peak + 1<<31 - uint64(rng.Intn(1<<20))
				case 1:
					when = peak + 1<<31
				case 2:
					when = peak + 1<<31 + uint64(rng.Intn(1<<20))
				default:
					when = peak + 1<<32 + uint64(rng.Intn(1<<20)) // 一整圈之外:拒(专杀回绕误判)
				}
			default:
				after = false
				when = now + half + uint64(rng.Int63n(int64(half)))
			}
			dead, mark = append(dead, false), append(mark, false)
			id := next
			next++
			h = hpush(h, ment{when, period, id})
			n++
			switch {
			case period > 0:
				nper++
				tm.Every(period, id)
			case after:
				tm.After(d, id)
			default:
				if !tm.At(when, id) {
					dead[id], n = true, n-1
					if len(stale) < 64 {
						stale = append(stale, id)
					}
				}
			}
			continue
		case r < 80 && removable && next > 0:
			if len(stale) > 0 && (n == 0 || rng.Intn(4) == 0) {
				if tm.Remove(stale[rng.Intn(len(stale))]) {
					t.Fatalf("op %d: 已不在的定时又撤成功", op)
				}
				continue
			}
			var e ment
			for e = h[rng.Intn(len(h))]; dead[e.id]; e = h[rng.Intn(len(h))] {
			}
			if !tm.Remove(e.id) {
				t.Fatalf("op %d: 活着的定时 %d(定在 %d,now=%d)撤不掉", op, e.id, e.when, now)
			}
			dead[e.id], n = true, n-1
			if e.period > 0 {
				nper--
			}
			if len(stale) < 64 {
				stale = append(stale, e.id)
			}
			continue
		}
		var jump int64
		switch k := rng.Intn(13); {
		case k == 1:
			jump = int64(1 + rng.Intn(300))
		case k == 2:
			jump = int64(span/1024) + int64(rng.Intn(1000))
		case k == 3:
			jump = int64(big) + int64(rng.Intn(100))
		case k == 4:
			jump = 4000 + int64(rng.Intn(200))
		case k == 5 && now > 0:
			jump = -int64(rng.Intn(int(min(now, 60)) + 1)) // 回退:结构的时间不跟着退
		default:
			jump = int64(rng.Intn(3))
		}
		now = uint64(int64(now) + jump)
		peak = max(peak, now)
		got := tm.Update(now)
		for len(h) > 0 && h[0].when <= peak {
			e := h[0]
			h = hpop(h)
			if dead[e.id] {
				continue
			}
			mark[e.id], marked = true, append(marked, e.id)
			if e.period > 0 {
				e.when = peak + e.period
				h = hpush(h, e)
			} else {
				n--
				if removable && len(stale) < 64 {
					stale = append(stale, e.id)
				}
			}
		}
		for _, id := range got {
			if !mark[id] {
				t.Fatalf("op %d: now=%d 发了未到期(或重复)的 %d", op, now, id)
			}
			mark[id] = false
		}
		for _, id := range marked {
			if mark[id] {
				t.Fatalf("op %d: now=%d 漏发 %d", op, now, id)
			}
		}
		marked = marked[:0]
		for len(h) > 0 && dead[h[0].id] {
			h = hpop(h)
		}
		earliest, has := uint64(0), len(h) > 0
		if has {
			earliest = h[0].when
		}
		if tm.Len() != n {
			t.Fatalf("op %d: Len=%d,应为 %d", op, tm.Len(), n)
		}
		if nx, ok := tm.(interface{ Next() (uint64, bool) }); ok {
			if got, ok := nx.Next(); ok != has || ok && got != earliest {
				t.Fatalf("op %d: Next=(%d,%v),应为 (%d,%v)", op, got, ok, earliest, has)
			}
		}
		if op%8 == 0 { // 结构不变量抽查:空闲链是随机访问,每步都走太慢;语义对账上面每步都做
			if err := tm.check(); err != nil {
				t.Fatalf("op %d: %v", op, err)
			}
		}
	}
}

func TestModelQueue(t *testing.T) {
	for _, slots := range [][]int{{60, 60, 24, 7}, {1000, 60, 60, 24, 7}, {1000, 60, 24, 24, 30}, {256, 64, 64}, {37}, {5, 4, 3, 2}, {60, 1, 60, 1}, {1, 60, 60, 24}} {
		span := uint64(1)
		for _, n := range slots {
			span *= uint64(n)
		}
		for seed := int64(1); seed <= 8; seed++ {
			model(t, func() timers { return newQueueT(slots...) }, true, seed, span, span-span/100, 0)
		}
	}
}

func keys(got []uint64) []uint64 {
	out := append([]uint64(nil), got...)
	slices.Sort(out)
	return out
}

func TestQueueBasic(t *testing.T) {
	q := NewQueue(100, 60, 60, 24)
	for at, key := range map[uint64]uint64{5: 5, 100: 100, 130: 130, 4000: 4000, 50000: 50000} {
		if !q.Add(at, key) {
			t.Fatalf("Add(%d) 没加进去", at)
		}
	}
	if got := q.Update(100); !slices.Equal(keys(got), []uint64{5, 100}) {
		t.Fatalf("Update(100) = %v", got)
	}
	if got := q.Update(100); len(got) != 0 {
		t.Fatalf("同刻再 Update = %v,应无到期", got)
	}
	if got := q.Update(129); len(got) != 0 {
		t.Fatalf("Update(129) = %v,应无到期", got)
	}
	if got := q.Update(130); !slices.Equal(got, []uint64{130}) {
		t.Fatalf("Update(130) = %v", got)
	}
	if got := q.Update(4000); !slices.Equal(got, []uint64{4000}) {
		t.Fatalf("Update(4000) = %v,二级的项到点应交出", got)
	}
	if got := q.Update(50000); !slices.Equal(got, []uint64{50000}) {
		t.Fatalf("Update(50000) = %v,三级的项到点应交出", got)
	}
	if q.Len() != 0 {
		t.Fatalf("Len = %d", q.Len())
	}
}

func TestQueueReturnOwned(t *testing.T) {
	q := NewQueue(0, 60)
	q.Add(0, 1)
	a := q.Update(0)
	q.Add(2, 2)
	b := q.Update(2)
	if !slices.Equal(a, []uint64{1}) || !slices.Equal(b, []uint64{2}) {
		t.Fatalf("a = %v, b = %v", a, b)
	}
	q.Add(5, 3)
	q.Add(5, 4)
	out := q.Update(5)
	keep := slices.Clone(out)
	for range keep {
		q.Add(6, 9)
	}
	if !slices.Equal(out, keep) {
		t.Fatalf("遍历中续压破坏了返回切片:%v", out)
	}
	if got := q.Update(6); len(got) != 2 {
		t.Fatalf("Update(6) = %v", got)
	}
}

func TestQueueFullCircle(t *testing.T) {
	q := NewQueue(0, 60, 60, 24)
	var want []uint64
	for i := uint64(0); i < 86000; i += 7 {
		q.Add(i, i)
		want = append(want, i)
	}
	var all []uint64
	cum := 0
	for _, tc := range []struct {
		name string
		to   uint64
	}{{"首表满圈", 60}, {"二级满圈", 3600}, {"三级满圈", 86400}} {
		all = append(all, q.Update(tc.to)...)
		for cum < len(want) && want[cum] <= tc.to {
			cum++
		}
		if got := keys(all); len(got) != cum || !slices.Equal(got, want[:cum]) {
			t.Fatalf("%s: 累计交出 %d 项,应为 %d", tc.name, len(got), cum)
		}
	}
	if q.Len() != 0 {
		t.Fatalf("Len = %d", q.Len())
	}
}

func TestQueueBackward(t *testing.T) {
	q := NewQueue(100, 60, 60)
	q.Add(150, 1)
	q.Add(90, 2)
	if got := keys(q.Update(50)); !slices.Equal(got, []uint64{2}) || q.Len() != 1 {
		t.Fatalf("回退: Update = %v, Len = %d", got, q.Len())
	}
	if got := q.Update(150); !slices.Equal(got, []uint64{1}) {
		t.Fatalf("Update(150) = %v", got)
	}
}

func TestQueueRemove(t *testing.T) {
	q := NewQueue(0, 60, 60)
	q.Update(10)
	q.Add(5, 1)
	q.Add(20, 2)
	q.Add(200, 3)
	q.Add(20, 4)
	q.Add(20, 4)
	if !q.Remove(5, 1) || q.Remove(5, 1) || !q.Remove(200, 3) || q.Remove(200, 3) || q.Remove(999, 9) || q.Len() != 3 {
		t.Fatalf("撤销结果不对, Len = %d", q.Len())
	}
	first, second := q.Remove(20, 4), q.Remove(20, 4)
	if !first || !second || q.Remove(20, 4) || q.Len() != 1 {
		t.Fatal("重复的 (时刻, key) 应能各撤一次")
	}
	if got := q.Update(20); !slices.Equal(got, []uint64{2}) {
		t.Fatalf("Update(20) = %v", got)
	}
}

func TestQueueRemoveFar(t *testing.T) {
	q := NewQueue(0, 60, 60)
	q.Add(5, 1)
	if q.Remove(1<<40, 1) || q.Len() != 1 {
		t.Fatalf("超远 at 不该撤到任何项,Len = %d", q.Len())
	}
}

func TestQueueRemoveCoarse(t *testing.T) {
	q := NewQueue(0, 60, 60)
	q.Add(1000, 7)
	q.Update(950) // 距离缩到 50:按距离该在首级,人还在第二级
	if !q.Remove(1000, 7) || q.Len() != 0 {
		t.Fatalf("撤不掉压在粗级的项, Len = %d", q.Len())
	}
	if got := q.Update(1010); len(got) != 0 {
		t.Fatalf("撤掉的又出了 %v", got)
	}
}

func TestQueueRemoveExact(t *testing.T) {
	q := NewQueue(0, 60, 60)
	q.Add(1000, 7)
	q.Add(1015, 7)
	if !q.Remove(1015, 7) || q.Remove(1015, 7) || !q.Remove(1000, 7) || q.Len() != 0 {
		t.Fatalf("撤的不是 (at, key) 都对上的那个, Len = %d", q.Len())
	}
	q.Update(30)
	q.Add(20, 8)
	if q.Remove(10, 8) || q.Len() != 1 {
		t.Fatalf("Len = %d", q.Len())
	}
	if !q.Remove(20, 8) || q.Len() != 0 {
		t.Fatalf("按它自己的时刻撤不掉, Len = %d", q.Len())
	}
}

func TestQueueCascade(t *testing.T) {
	q := NewQueue(0, 60, 60)
	q.Add(130, 1) // 距离 130:装不进首级,在二级第 2 格(120~179)
	q.Update(120)
	if q.levels[1].items != 0 || q.levels[0].items != 1 {
		t.Fatalf("跨格后二级应摘净、项落首级: 二级 %d 格有值, 首级 %d 格有值", q.levels[1].items, q.levels[0].items)
	}
	for now := uint64(121); now < 130; now++ {
		if got := q.Update(now); len(got) != 0 {
			t.Fatalf("Update(%d) 早出 %v", now, got)
		}
	}
	if got := q.Update(130); !slices.Equal(got, []uint64{1}) {
		t.Fatalf("Update(130) = %v", got)
	}
}

func TestQueueHeads(t *testing.T) {
	for _, slots := range [][]int{{1, 60}, {5, 31}, {32, 33}, {1000, 60}} {
		q := NewQueue(0, slots...)
		for i := range q.levels {
			if len(q.levels[i].head) != slots[i] {
				t.Fatalf("slots%v: 第 %d 级 head 长度 %d,应为 %d", slots, i, len(q.levels[i].head), slots[i])
			}
		}
		now := uint64(0)
		if n := testing.AllocsPerRun(100, func() {
			for i := uint64(0); i < 20; i++ {
				q.Add(now+i, i+1)
			}
			for i := uint64(0); i < 20; i++ {
				q.Remove(now+i, i+1)
			}
			now += 20
			q.Update(now - 1)
		}); n != 0 {
			t.Fatalf("slots%v: 稳态压入/撤销/推进 %v 次分配", slots, n)
		}
		if q.Len() != 0 {
			t.Fatalf("slots%v: Len = %d", slots, q.Len())
		}
	}
}

func TestQueuePool(t *testing.T) {
	q := NewQueue(0, 60, 60)
	for i := uint64(1); i <= 10; i++ {
		q.Add(i, i)
	}
	if got := q.Update(10); len(got) != 10 {
		t.Fatalf("Update = %v", got)
	}
	peak := len(q.nodes)
	if peak == 0 {
		t.Fatal("项池空")
	}
	for i := uint64(0); i < 3; i++ {
		if got := q.Update(20 + i); len(got) != 0 || len(q.nodes) != peak {
			t.Fatalf("空帧后项池收缩: nodes=%d,峰值 %d", len(q.nodes), peak)
		}
	}
	for i := uint64(1); i <= 10; i++ {
		q.Add(30+i, i)
	}
	if len(q.nodes) != peak || q.free != 0 {
		t.Fatalf("复用后项池增长: nodes=%d,峰值 %d, free=%d", len(q.nodes), peak, q.free)
	}
	if err := q.check(); err != nil {
		t.Fatal(err)
	}
}

func TestQueueHorizon(t *testing.T) {
	q := NewQueue(10, 60, 60)
	if !q.Add(10+3599, 1) || q.Add(10+3600, 2) || q.Len() != 1 {
		t.Fatalf("量程边沿: Len = %d", q.Len())
	}
	if got := q.Update(3608); len(got) != 0 {
		t.Fatalf("差一格早出 %v", got)
	}
	if got := q.Update(3610); !slices.Equal(got, []uint64{1}) {
		t.Fatalf("到点没出 %v", got)
	}
	if err := q.check(); err != nil {
		t.Fatal(err)
	}
}

func TestQueueNewPanics(t *testing.T) {
	// tooWide:格号是 uint32,这么多格装不下(32 位平台上溢成 0,同样该拒);末行 64^11 溢出。
	tooWide := int(uint64(1) << 32)
	for _, slots := range [][]int{nil, {0}, {-1}, {60, 0}, {tooWide}, {64, 64, 64, 64, 64, 64, 64, 64, 64, 64, 64}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("NewQueue%v 应 panic", slots)
				}
			}()
			NewQueue(0, slots...)
		}()
	}
}

func TestQueueNoAlloc(t *testing.T) {
	q := NewQueue(0, 60, 60, 24)
	now := uint64(0)
	if n := testing.AllocsPerRun(1000, func() {
		q.Add(now+5, 7)
		q.Remove(now+5, 7)
		q.Add(now+5, 8)
		q.Remove(now+5, 8)
		now++
		q.Update(now)
	}); n != 0 {
		t.Fatalf("无到期时每次 %v 次分配", n)
	}
	if n := testing.AllocsPerRun(1000, func() {
		q.Add(now+1, 7)
		now++
		q.Update(now)
	}); n != 1 {
		t.Fatalf("交出到期项每次 %v 次分配,应只有返回切片 1 次", n)
	}
}

func TestQueueSize(t *testing.T) {
	NewQueue(0, 1000, 60, 60, 24, 7)
	var q Queue
	t.Logf("Queue{1000,60,60,24,7}: 本体 %d B + %d 级 × %d B;各级 head 固定 %d B;每项 %d B",
		unsafe.Sizeof(q), 5, unsafe.Sizeof(level{}), 4*(1000+60+60+24+7), unsafe.Sizeof(node{}))
}

func (q *Queue) check() error {
	seen := make([]bool, len(q.nodes))
	live := 0
	for i := range q.levels {
		l := &q.levels[i]
		if len(l.head) != int(l.n) {
			return fmt.Errorf("%d 级 head 长度 %d,应为 %d", i, len(l.head), l.n)
		}
		used := 0
		for slot := uint32(0); slot < uint32(l.n); slot++ {
			for n := l.head[slot]; n > 0; n = q.nodes[n-1].next {
				if seen[n-1] {
					return fmt.Errorf("节点 %d 重复在链(或成环)", n-1)
				}
				seen[n-1] = true
				e := &q.nodes[n-1]
				if e.at <= q.now {
					return fmt.Errorf("已到期的 %d 还在 %d 级 %d 格", e.key, i, slot)
				}
				if l.index(e.at, q.now) != slot {
					return fmt.Errorf("%d 级 %d 格里的 %d 定在 %d,位不符", i, slot, e.key, e.at)
				}
				live++
			}
			if l.head[slot] != 0 {
				used++
			}
		}
		if used != l.items {
			return fmt.Errorf("%d 级有值格 %d,items=%d 不平", i, used, l.items)
		}
		if l.items > 0 && l.cur != q.now/l.step {
			return fmt.Errorf("%d 级 cur=%d,应为 now/step=%d", i, l.cur, q.now/l.step)
		}
	}
	if live != q.total {
		return fmt.Errorf("在表 %d,Len=%d", live, q.total)
	}
	free := 0
	for n := q.free; n > 0; {
		if seen[n-1] {
			return fmt.Errorf("空闲链成环于 %d(或与活节点重叠)", n-1)
		}
		seen[n-1] = true
		free++
		n = q.nodes[n-1].next
	}
	if free != len(q.nodes)-live {
		return fmt.Errorf("空闲 %d,应为 %d", free, len(q.nodes)-live)
	}
	return nil
}
