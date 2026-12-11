package timer

type node struct {
	at, key uint64
	next    int32 // 项池下标+1,0 = 链尾
}

// 每 step 个时刻一格、共 n 格;head 元素 0 = 空,否则 = 项池下标+1。
type level struct {
	step, n, span, cur uint64 // span = step × n;cur = now/step
	items              int    // 非空格数
	head               []int32
}

// 多级刻度表:项落在装得下它的最细一级;Update 由粗到细摘走路过的格,到期的交出,没到期的按剩余距离挂回更细级。
type Queue struct {
	levels []level
	nodes  []node // 各级共享项池:无指针,GC 不扫
	free   int32
	now    uint64
	total  int
}

// 内存:固定 4·Σn B,每项 +24 B;量程 = Πslots。
func NewQueue(now uint64, slots ...int) *Queue {
	if len(slots) == 0 {
		panic("timer: NewQueue 至少要一级刻度")
	}
	q := &Queue{now: now, levels: make([]level, len(slots))}
	step := uint64(1)
	for i, n := range slots {
		if n <= 0 || uint64(n) >= 1<<32 || ^uint64(0)/step < uint64(n) {
			panic("timer: NewQueue 各级槽数须在 [1, 2^32) 内,且量程不得溢出")
		}
		q.levels[i] = level{step: step, n: uint64(n), span: step * uint64(n), head: make([]int32, n)}
		step *= uint64(n)
	}
	return q
}

func (q *Queue) Add(at, key uint64) bool {
	d := max(at, q.now) - q.now
	if d >= q.levels[len(q.levels)-1].span {
		return false
	}
	l := &q.levels[q.locate(d)]
	q.push(l, l.index(at, q.now), q.alloc(at, key))
	q.total++
	return true
}

func (q *Queue) Remove(at, key uint64) bool {
	lv := q.locate(max(at, q.now) - q.now)
	for ; lv < len(q.levels); lv++ { // 从细到粗:项留在上次压入那一级,只按此刻的距离定级会找空
		l := &q.levels[lv]
		if l.items == 0 {
			continue
		}
		slot := l.index(at, q.now)
		prev, n := int32(0), l.head[slot]
		for n > 0 {
			nx := q.nodes[n-1].next
			if q.nodes[n-1].at != at || q.nodes[n-1].key != key {
				prev, n = n, nx
				continue
			}
			if prev == 0 {
				l.head[slot] = nx
			} else {
				q.nodes[prev-1].next = nx
			}
			if l.head[slot] == 0 {
				l.items--
			}
			q.freeNode(n)
			q.total--
			return true
		}
	}
	return false
}

func (q *Queue) Update(now uint64) []uint64 {
	var out []uint64
	now = max(now, q.now)
	q.now = now
	for i := len(q.levels) - 1; i > 0; i-- {
		if l := &q.levels[i]; l.items > 0 {
			if last := now / l.step; last != l.cur {
				out = q.drain(out, l, last)
			}
		}
	}
	if l := &q.levels[0]; l.items > 0 {
		out = q.drain(out, l, now) // 首级一格一个时刻,当前格也要重查:已过的项都压在这儿
	}
	return out
}

func (q *Queue) Len() int { return q.total }

func (q *Queue) alloc(at, key uint64) int32 {
	if q.free > 0 {
		id := q.free
		q.free = q.nodes[id-1].next
		q.nodes[id-1].at, q.nodes[id-1].key = at, key
		return id
	}
	q.nodes = append(q.nodes, node{at: at, key: key})
	return int32(len(q.nodes))
}

func (q *Queue) push(l *level, slot uint32, id int32) {
	if l.items == 0 {
		l.cur = q.now / l.step
	}
	if l.head[slot] == 0 {
		l.items++
	}
	q.nodes[id-1].next = l.head[slot]
	l.head[slot] = id
}

func (q *Queue) locate(d uint64) int {
	for i := range q.levels {
		if d < q.levels[i].span {
			return i
		}
	}
	return len(q.levels) - 1
}

// 首级 step 恒为 1,绕开除法。
func (l *level) index(at, now uint64) uint32 {
	at = max(at, now)
	if l.step == 1 {
		return uint32(at % l.n)
	}
	return uint32(at / l.step % l.n)
}

// 两端都算:cur..last。
func (q *Queue) drain(out []uint64, l *level, last uint64) []uint64 {
	if cnt := last - l.cur + 1; cnt >= l.n {
		for slot := uint32(0); slot < uint32(l.n); slot++ {
			if l.head[slot] != 0 {
				out = q.take(out, l, slot)
			}
		}
	} else {
		slot := uint32(l.cur % l.n)
		for ; cnt > 0; cnt-- {
			if l.head[slot] != 0 {
				out = q.take(out, l, slot)
			}
			if slot++; slot == uint32(l.n) {
				slot = 0
			}
		}
	}
	l.cur = last
	return out
}

func (q *Queue) take(out []uint64, l *level, slot uint32) []uint64 {
	n := l.head[slot]
	l.head[slot], l.items = 0, l.items-1 // 整格摘净:到期交出,没到期重挂
	for n > 0 {
		nx, at, key := q.nodes[n-1].next, q.nodes[n-1].at, q.nodes[n-1].key
		if at <= q.now {
			q.total--
			out = append(out, key)
			q.freeNode(n)
		} else {
			q.hang(n, at)
		}
		n = nx
	}
	return out
}

// 没到期的项离到期已不足原级 step,落同级或更细级。
func (q *Queue) hang(id int32, at uint64) {
	l := &q.levels[q.locate(at-q.now)]
	q.push(l, l.index(at, q.now), id)
}

func (q *Queue) freeNode(id int32) {
	q.nodes[id-1] = node{next: q.free}
	q.free = id
}
