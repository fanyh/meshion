package meshion

import (
	"context"
	"runtime/pprof"
	"sort"
	"strconv"
	"time"
)

// ActorStat 逐字段采样,数字不属同一时刻,不可作控制流依据。
type ActorStat struct {
	Handle  Handle
	Alias   string
	MQLen   int
	MQTotal uint64
	Served  int64
	Busy    time.Duration // 累计分发耗时
	InCall  int
}

func Stats() []ActorStat {
	ps := procs()
	out := make([]ActorStat, len(ps))
	for i, p := range ps {
		aliasesMu.Lock()
		alias := p.alias
		aliasesMu.Unlock()
		p.sessMu.Lock()
		incall := len(p.sessions)
		p.sessMu.Unlock()
		out[i] = ActorStat{
			Handle: p.handle, Alias: alias,
			MQLen: p.m.length(), MQTotal: p.m.total.Load(),
			Served: p.served.Load(), Busy: time.Duration(p.busyNS.Load()),
			InCall: incall,
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Handle < out[j].Handle })
	return out
}

// labelSelf 打 handle 标签,pprof 按 -tagfocus=handle=N 归因。
func labelSelf(h Handle) {
	pprof.SetGoroutineLabels(pprof.WithLabels(context.Background(), pprof.Labels("handle", strconv.FormatUint(uint64(h), 10))))
}
