package meshion

import (
	"time"
)

const monitorInterval = 5 * time.Second

// monStart 存 time.Since(processStart):两端都走单调钟,NTP 回拨不影响判定。
var processStart = time.Now()

type monitorDue struct {
	h   Handle
	msg *Message
	age time.Duration
}

func monitorLoop() {
	t := time.NewTicker(monitorInterval)
	defer t.Stop()
	reported := map[*proc]*Message{}
	for {
		select {
		case <-exit:
			return
		case <-t.C:
			due, next := checkEndless(procs(), reported)
			reported = next
			for _, d := range due {
				Logger.Printf("[endless] pid handle=%d 卡在 %T 已 %v", d.h, d.msg.Msg, d.age.Round(time.Millisecond))
			}
		}
	}
}

// 写序:serve 先写 monStart 再写 monMsg;这里先读 monMsg 再读 monStart。
// dedup 每 tick 从活表重建,不再卡的条目自然释放。
func checkEndless(ps []*proc, reported map[*proc]*Message) ([]monitorDue, map[*proc]*Message) {
	var due []monitorDue
	var next map[*proc]*Message
	for _, p := range ps {
		msg := p.monMsg.Load()
		if msg == nil {
			continue
		}
		age := time.Since(processStart) - time.Duration(p.monStart.Load())
		if age < monitorInterval {
			continue
		}
		if next == nil {
			next = make(map[*proc]*Message, len(reported))
		}
		next[p] = msg
		if reported[p] != msg {
			due = append(due, monitorDue{p.handle, msg, age})
		}
	}
	return due, next
}
