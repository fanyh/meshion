package meshion

import (
	"fmt"
	"sync"
	"sync/atomic"
)

var mqwatchmark = 1024

func setwatchmark(n int) {
	if n < 64 {
		panic(fmt.Sprintf("[meshion][cfg] mq_watchmark = %d, 下限 64", n))
	}
	mqwatchmark = n
}

func newMq() mq {
	return mq{watch: mqwatchmark, signal: make(chan struct{}, 1)}
}

// head 索引推进不移动切片头;取走最后一条时 q[:0] 归零。
type mq struct {
	mu      sync.Mutex
	q       []*Message
	head    int
	exiting atomic.Bool
	total   atomic.Uint64
	watch   int // 上次报警的堆积量,翻倍再报,清空复位;锁内
	signal  chan struct{}
}

func (m *mq) push(msg *Message) error {
	m.mu.Lock()
	if m.exiting.Load() {
		m.mu.Unlock()
		return ErrNoService
	}
	if m.head > 0 && len(m.q) == cap(m.q) {
		n := copy(m.q, m.q[m.head:]) // 扩容前裁剪 head 之前的死区
		m.q = m.q[:n]
		m.head = 0
	}
	m.q = append(m.q, msg)
	m.total.Add(1)
	m.mu.Unlock()
	m.wake()
	return nil
}

func (m *mq) tryPop() (*Message, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var msg *Message
	n := len(m.q) - m.head
	if n > 0 {
		msg = m.q[m.head]
		m.q[m.head] = nil
		m.head++
	}
	if n == 1 {
		if cap(m.q) > mqwatchmark {
			m.q = nil
		} else {
			m.q = m.q[:0]
		}
		m.head = 0
		m.watch = mqwatchmark
		return msg, 0
	}
	if n >= m.watch*2 {
		m.watch = n
		return msg, n
	}
	return msg, 0
}

func (m *mq) pop() (*Message, int) {
	for {
		if m.exiting.Load() {
			return nil, 0
		}
		msg, lv := m.tryPop()
		if msg != nil {
			return msg, lv
		}
		<-m.signal
	}
}

func (m *mq) length() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.q) - m.head
}

func (m *mq) exit() {
	m.exiting.Store(true)
	m.wake()
}

func (m *mq) wake() {
	select {
	case m.signal <- struct{}{}:
	default:
	}
}
