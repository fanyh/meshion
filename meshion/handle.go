package meshion

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var (
	handles    sync.Map
	nextHandle atomic.Uint32
	bindMu     sync.Mutex // retired 置位与 bind 同锁:置位后不再有 Store,retireAll 单轮 Range 即完备
	retired    atomic.Bool

	aliases   sync.Map
	aliasesMu sync.Mutex
)

type Handle uint32

func Alias(h Handle, alias string) error {
	p, ok := queryByHandle(h)
	if !ok {
		return ErrNoService
	}
	aliasesMu.Lock()
	defer aliasesMu.Unlock()
	if alias == "" {
		return ErrAliasEmpty
	}
	if p.m.exiting.Load() {
		return ErrNoService
	}
	if p.alias != "" {
		return ErrAliasOnce
	}
	if _, ok := aliases.Load(alias); ok {
		return ErrAliasRepeated
	}
	aliases.Store(alias, h)
	p.alias = alias
	return nil
}

// Query 二次验表:alias 在 proc 出表前后有残影窗口。
func Query(alias string) (Handle, bool) {
	v, ok := aliases.Load(alias)
	if !ok {
		return 0, false
	}
	h := v.(Handle)
	if _, ok := queryByHandle(h); !ok {
		return 0, false
	}
	return h, true
}

// Done 在 OnRelease 与在途 Call 清算后关闭;未知 handle 返回已关闭通道。
func Done(h Handle) <-chan struct{} {
	if p, ok := queryByHandle(h); ok {
		return p.done
	}
	ch := make(chan struct{})
	close(ch)
	return ch
}

func procs() []*proc {
	var ps []*proc
	handles.Range(func(_, v any) bool {
		ps = append(ps, v.(*proc))
		return true
	})
	return ps
}

// 回绕时跳过 0(查无哨兵)与仍占用的 handle。
func allocHandle() Handle {
	for {
		h := Handle(nextHandle.Add(1))
		if h == 0 {
			continue
		}
		if _, taken := handles.Load(h); !taken {
			return h
		}
	}
}

func bindHandle(h Handle, p *proc) bool {
	bindMu.Lock()
	defer bindMu.Unlock()
	if retired.Load() {
		return false
	}
	handles.Store(h, p)
	return true
}

func queryByHandle(h Handle) (*proc, bool) {
	p, ok := handles.Load(h)
	if !ok {
		return nil, false
	}
	return p.(*proc), true
}

func resolve(target any) *proc {
	switch v := target.(type) {
	case Handle:
		p, _ := queryByHandle(v)
		return p
	case string:
		h, ok := Query(v)
		if !ok {
			return nil
		}
		p, _ := queryByHandle(h)
		return p
	default:
		Logger.Printf("[resolve] 无法寻址的目标类型 %T: %v", target, target)
		return nil
	}
}

func releaseHandle(h Handle) {
	v, ok := handles.LoadAndDelete(h)
	if !ok {
		return
	}
	p := v.(*proc)
	defer close(p.done)
	aliasesMu.Lock() // 锁内读 p.alias:与 Alias 互斥
	if p.alias != "" {
		aliases.Delete(p.alias)
	}
	aliasesMu.Unlock()
}

func retireAll() {
	bindMu.Lock()
	retired.Store(true)
	bindMu.Unlock()
	var ps []*proc
	handles.Range(func(_, v any) bool {
		ps = append(ps, v.(*proc))
		return true
	})
	for _, p := range ps {
		p.m.exit()
	}
}

func waitHandlesEmpty() {
	for {
		time.Sleep(1 * time.Second)
		var left []Handle
		handles.Range(func(k, _ any) bool {
			left = append(left, k.(Handle))
			return true
		})
		if len(left) == 0 {
			return
		}
		sort.Slice(left, func(i, j int) bool { return left[i] < left[j] })
		Logger.Printf("[run] 等待退出,剩余 %d 个: %v", len(left), left)
	}
}
