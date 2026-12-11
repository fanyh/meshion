package timer

import "time"

const (
	nearShift  = 8
	nearSize   = 1 << nearShift
	nearMask   = nearSize - 1
	levelShift = 6
	levelSize  = 1 << levelShift
	levelMask  = levelSize - 1
)

type wnode struct {
	fn     func()
	expire uint32 // 绝对 tick
	next   int32  // 同槽单链,存下标+1,0 = 无
}

type wslot struct{ head, tail int32 }

// 分层时间轮:near 256 格,之上 4 层各 64 格,逐层降解到 near 才触发。
type Wheel struct {
	tick  time.Duration
	near  [nearSize]wslot
	level [4][levelSize]wslot
	nodes []wnode
	fired []int32  // 本趟触发的节点,复用
	cnt   [5]int32 // 各级在链节点数:near = cnt[0],level[l] = cnt[l+1]
	free  int32    // 空闲链头,存下标+1,0 = 无
	live  int32
	clock uint32 // 走到的格,32 位回绕
	base  uint64 // 走过的最远全宽格数,只进不退:expire 与半程判断的基准
	busy  bool
}

// 量程 2^31 格:1µs≈36min、1ms≈24.8d、10ms≈248d、1s≈68y。
func NewWheel(tick time.Duration) *Wheel {
	if tick <= 0 {
		panic("timer: NewWheel tick 须为正")
	}
	return &Wheel{tick: tick}
}

func (w *Wheel) Timeout(at time.Duration, fn func()) bool {
	var q uint64
	if at > 0 {
		q = (uint64(at)-1)/uint64(w.tick) + 1
	}
	expire := w.clock
	if q > w.base {
		d := q - w.base
		if d >= 1<<31 { // 半程判全宽:一整圈外的 at 在 32 位里回绕成"很近"
			return false
		}
		expire += uint32(d)
	}
	i := len(w.nodes)
	if w.free > 0 {
		i = int(w.free) - 1
		w.free = w.nodes[i].next
	} else {
		w.nodes = append(w.nodes, wnode{})
	}
	w.nodes[i].fn, w.nodes[i].expire, w.nodes[i].next = fn, expire, 0
	w.live++
	w.link(int32(i))
	return true
}

func (w *Wheel) Update(now time.Duration) {
	if w.busy {
		return
	}
	w.busy = true
	w.fired = w.fired[:0]
	b := uint64(max(now, 0)) / uint64(w.tick)
	old := w.base
	w.base = max(old, b) // 只进不退:回退才落得上"原地"
	w.take()             // 先取当前格:定在已过时刻的在这儿
	if b > old {
		for d := b - old; d > 0; {
			if w.cnt == [5]int32{} { // 轮空:直达
				w.clock = uint32(b)
				break
			}
			s := min(d, 1<<31-1) // advance 的 int32 差值判前进要求 < 2^31
			w.advance(w.clock + uint32(s))
			d -= s
		}
	}
	done := 0
	defer func() {
		for ; done < len(w.fired); done++ {
			w.release(w.fired[done])
		}
		w.busy = false
	}()
	for done < len(w.fired) {
		i := w.fired[done]
		done++ // 先于 fn:fn panic 时清理只回收还没处置的
		fn := w.nodes[i].fn
		w.release(i)
		fn()
	}
}

func (w *Wheel) Len() int { return int(w.live) }

// 与当前格同一个 256 格块落 near;否则落与当前块同属一个更大块的最低一层。
func (w *Wheel) link(i int32) {
	expire, cur := w.nodes[i].expire, w.clock
	w.nodes[i].next = 0 // 降解来的节点还挂着旧链的后继
	var s *wslot
	if expire|nearMask == cur|nearMask {
		s = &w.near[expire&nearMask]
		w.cnt[0]++
	} else {
		mask := uint32(nearSize << levelShift)
		lv := 0
		for ; lv < 3; lv++ {
			if expire|(mask-1) == cur|(mask-1) {
				break
			}
			mask <<= levelShift
		}
		s = &w.level[lv][(expire>>(nearShift+lv*levelShift))&levelMask]
		w.cnt[lv+1]++
	}
	if s.head == 0 {
		s.head = i + 1
	} else {
		w.nodes[s.tail-1].next = i + 1
	}
	s.tail = i + 1
}

// cur 领先 clock 须 < 2^31 格(int32 差值判前进)。
func (w *Wheel) advance(cur uint32) {
	for int32(cur-w.clock) > 0 {
		if w.cnt[0] > 0 {
			w.shift()
			w.take()
			continue
		}
		lv := 1
		for lv < 5 && w.cnt[lv] == 0 {
			lv++
		}
		if lv == 5 { // 全空:直达
			w.clock = cur
			return
		}
		s := nearShift + (lv-1)*levelShift // 一步跳到最低非空级下一格边界的前一格,shift 进界降解
		nb := ((uint64(w.clock) >> uint(s)) + 1) << uint(s)
		if int32(uint32(nb-1)-cur) >= 0 {
			w.clock = cur
			return
		}
		w.clock = uint32(nb - 1)
		w.shift()
		w.take()
	}
}

func (w *Wheel) take() {
	s := &w.near[w.clock&nearMask]
	c := int32(0)
	for n := s.head; n > 0; c++ {
		next := w.nodes[n-1].next
		w.fired = append(w.fired, n-1)
		n = next
	}
	w.cnt[0] -= c
	*s = wslot{}
}

func (w *Wheel) shift() {
	w.clock++
	if w.clock == 0 { // 32 位回绕:最高层 0 格整体降解
		w.move(3, 0)
		return
	}
	if w.clock&nearMask != 0 {
		return
	}
	for t, lv := w.clock>>nearShift, 0; lv < 4; lv++ {
		if i := t & levelMask; i != 0 {
			w.move(lv, i)
			break
		}
		t >>= levelShift
	}
}

func (w *Wheel) move(lv int, i uint32) {
	s := &w.level[lv][i]
	c := int32(0)
	for n := s.head; n > 0; c++ {
		next := w.nodes[n-1].next
		w.link(n - 1)
		n = next
	}
	w.cnt[lv+1] -= c
	*s = wslot{}
}

func (w *Wheel) release(i int32) {
	w.nodes[i] = wnode{next: w.free}
	w.free = i + 1
	w.live--
}
