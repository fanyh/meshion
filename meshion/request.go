package meshion

import (
	"iter"
	"sync"
	"time"
)

type RequestItem struct {
	Target any
	Msg    any
}

type requestCompletion struct {
	index  int
	result Result
}

// RequestGroup 每成员一次普通请求 + 桥 goroutine 转投 out 信箱;收摊时在途桥 dropSession 立碑,每成员恰好一条 Result。
type RequestGroup struct {
	source  Handle
	items   []RequestItem
	mu      sync.Mutex // 护 started/err
	started bool
	err     error
}

func Request(specs ...RequestItem) *RequestGroup {
	return &RequestGroup{items: append([]RequestItem(nil), specs...)}
}

func (b *ActorBase) Request(specs ...RequestItem) *RequestGroup {
	return &RequestGroup{source: b.source(), items: append([]RequestItem(nil), specs...)}
}

func (g *RequestGroup) Select(timeout time.Duration) iter.Seq2[int, Result] {
	return func(yield func(int, Result) bool) {
		g.mu.Lock()
		if g.started {
			g.mu.Unlock()
			return
		}
		g.started = true
		g.mu.Unlock()

		expired := make(chan struct{})
		defer close(expired)
		out := g.sendRequests(expired)
		var deadline <-chan time.Time
		if timeout > 0 {
			timer := time.NewTimer(timeout)
			defer timer.Stop()
			deadline = timer.C
		}
		done := make([]bool, len(g.items))
		for n := 0; n < len(g.items); n++ {
			select {
			case c := <-out:
				done[c.index] = true
				if !yield(c.index, c.result) {
					return
				}
			case <-deadline:
				g.mu.Lock()
				g.err = ErrTimeout
				g.mu.Unlock()
				for i := range done {
					if !done[i] && !yield(i, Result{Err: ErrTimeout}) {
						return
					}
				}
				return
			}
		}
	}
}

func (g *RequestGroup) sendRequests(quit <-chan struct{}) <-chan requestCompletion {
	out := make(chan requestCompletion, len(g.items)) // cap=成员数,桥投递永不阻塞
	for i, spec := range g.items {
		ch, dst, session, err := dispatchRequest(g.source, spec.Target, spec.Msg)
		if err != nil {
			out <- requestCompletion{i, Result{Err: err}}
			continue
		}
		go func() {
			select {
			case r := <-ch:
				out <- requestCompletion{i, r}
			case <-quit:
				dst.dropSession(session, ch)
			}
		}()
	}
	return out
}

func (g *RequestGroup) Err() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.err
}

func dispatchRequest(source Handle, target any, msg any) (chan Result, *proc, uint32, error) {
	dst := resolve(target)
	if dst == nil {
		return nil, nil, 0, ErrNoService
	}
	session, ch := dst.allocSession()
	if err := dst.push(source, msg, session); err != nil {
		dst.releaseSession(session)
		return nil, nil, 0, err
	}
	return ch, dst, session, nil
}
