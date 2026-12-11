// Package debug 调试台 actor:telnet 命令台 + pprof 采样端点,只读观测 + 显式 kill。
package debug

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

var Logger = log.New(os.Stderr, "[debug]", log.LstdFlags|log.Lmsgprefix|log.Lshortfile)

type ConnID = socket.ConnID

type Config struct {
	Console string // telnet 命令台:nc <addr>,一行一命令
	Pprof   string // http 采样端点:/debug/pprof/*
}

type topDone struct{ id ConnID }

type Console struct {
	meshion.ActorBase
	Cfg Config

	lid   socket.ConnID
	conns map[ConnID]bool // 在册连接,串行域独占

	prev     map[meshion.Handle]meshion.ActorStat // top 的上一帧
	frame    time.Time
	sampling bool // top 采样中,串行域独占
	srv      *http.Server
}

func (c *Console) OnInit() error {
	c.conns = map[ConnID]bool{} // Open 事件在 Init 返回前已排队,先建表
	if c.Cfg.Console != "" {
		lid, err := socket.Listen(socket.Config{Addr: c.Cfg.Console}, socket.LineFramer, c.Self())
		if err != nil {
			return err
		}
		c.lid = lid
	}
	if c.Cfg.Pprof != "" {
		srv, err := startPprof(c.Cfg.Pprof)
		if err != nil {
			return err
		}
		c.srv = srv
	}
	return nil
}

func (c *Console) OnSocket(m *meshion.Message) {
	switch v := m.Msg.(type) {
	case socket.Open:
		c.conns[v.ID] = true
	case socket.Data:
		c.exec(v.ID, strings.TrimSpace(string(v.Data)))
	case socket.Closed:
		socket.Close(v.ID)
		delete(c.conns, v.ID)
	}
}

func (c *Console) OnMessage(m *meshion.Message) {
	d, ok := m.Msg.(topDone)
	if !ok {
		c.ActorBase.OnMessage(m)
		return
	}
	c.sampling = false
	c.report(d.id)
}

func (c *Console) OnRelease() error {
	for id := range c.conns {
		socket.Close(id)
	}
	socket.Close(c.lid)
	if c.srv != nil {
		_ = c.srv.Close()
	}
	return nil
}

// 响应以单独一行 "." 收尾,脚本据此判读完。
func (c *Console) exec(id ConnID, line string) {
	if line == "" {
		return
	}
	f := strings.Fields(line)
	switch f[0] {
	case "help":
		c.reply(id, help)
	case "list":
		c.reply(id, c.list())
	case "stat":
		h, _ := handleArg(f)
		c.reply(id, c.stat(h))
	case "top":
		c.top(id)
	case "kill":
		c.reply(id, c.kill(f))
	case "dump":
		c.reply(id, c.dump())
	case "pprof":
		c.reply(id, pprofUsage(c.Cfg.Pprof))
	default:
		c.reply(id, "未知命令: "+f[0]+"(help 看清单)")
	}
}

const help = `list            全表 handle / 别名(地址簿)
stat [handle]   运行数字:mq 堆积 / 在途 call / 累计分发 / 累计耗时
top             1s 采样出榜:QPS + 平均处理耗时,前 10
kill <h|name>   处决一个 actor(幂等)
dump            全量 goroutine 栈写进日志
pprof           采样端点与火焰图用法`

func (c *Console) reply(id ConnID, s string) {
	for _, line := range strings.Split(strings.TrimSuffix(s, "\n"), "\n") {
		_ = socket.Write(id, []byte(line))
	}
	_ = socket.Write(id, []byte("."))
}

func (c *Console) list() string {
	rows := []string{"handle\talias"}
	for _, s := range meshion.Stats() {
		rows = append(rows, fmt.Sprintf("%d\t%s", s.Handle, s.Alias))
	}
	return table(rows)
}

func (c *Console) stat(h meshion.Handle) string {
	rows := []string{"handle\talias\tmq\tinflight\tserved\tbusy"}
	for _, s := range meshion.Stats() {
		if h != 0 && s.Handle != h {
			continue
		}
		rows = append(rows, fmt.Sprintf("%d\t%s\t%d\t%d\t%d\t%v",
			s.Handle, s.Alias, s.MQLen, s.InCall, s.Served, s.Busy.Round(time.Microsecond)))
	}
	if len(rows) == 1 {
		return "查无此 handle"
	}
	return table(rows)
}

func (c *Console) kill(f []string) string {
	if len(f) < 2 {
		return "用法: kill <handle|alias>"
	}
	if h, err := strconv.ParseUint(f[1], 10, 32); err == nil {
		meshion.Kill(meshion.Handle(h))
	} else {
		meshion.Kill(f[1])
	}
	return "已投"
}

// 栈写日志而非回写:控制台回写会淹没待发队列。
func (c *Console) dump() string {
	if err := pprof.Lookup("goroutine").WriteTo(Logger.Writer(), 2); err != nil {
		return "dump 失败: " + err.Error()
	}
	return fmt.Sprintf("已写日志(goroutine=%d)", runtime.NumGoroutine())
}

// QPS = Δserved/Δt,平均耗时 = Δbusy/Δserved。采样中拒绝重入:第二次 top 会换掉基准帧,第一次的差分就错了。
func (c *Console) top(id ConnID) {
	if c.sampling {
		c.reply(id, "采样进行中,稍后再试")
		return
	}
	c.sampling = true
	c.prev, c.frame = snapshot(), time.Now()
	c.reply(id, "采样中,1s 后出榜")
	self := c.Self()
	time.AfterFunc(time.Second, func() { _ = meshion.Send(self, topDone{id}) })
}

func (c *Console) report(id ConnID) {
	dt := time.Since(c.frame).Seconds()
	type row struct {
		h   meshion.Handle
		qps float64
		avg time.Duration
		mq  int
	}
	rows := []row{}
	now := snapshot()
	for h, s := range now {
		p, ok := c.prev[h]
		if !ok || s.Served <= p.Served {
			continue
		}
		n := s.Served - p.Served
		rows = append(rows, row{h, float64(n) / dt, time.Duration(s.Busy-p.Busy) / time.Duration(n), s.MQLen})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].qps > rows[j].qps })
	out := []string{"handle\tqps\tavg\tmq"}
	for i, r := range rows {
		if i == 10 {
			break
		}
		out = append(out, fmt.Sprintf("%d\t%.0f\t%v\t%d", r.h, r.qps, r.avg.Round(time.Microsecond), r.mq))
	}
	c.reply(id, table(out))
}

func handleArg(f []string) (meshion.Handle, bool) {
	if len(f) < 2 {
		return 0, false
	}
	h, err := strconv.ParseUint(f[1], 10, 32)
	if err != nil {
		return 0, false
	}
	return meshion.Handle(h), true
}

func snapshot() map[meshion.Handle]meshion.ActorStat {
	m := make(map[meshion.Handle]meshion.ActorStat, 64)
	for _, s := range meshion.Stats() {
		m[s.Handle] = s
	}
	return m
}

func table(rows []string) string {
	var sb strings.Builder
	w := tabwriter.NewWriter(&sb, 0, 2, 2, ' ', 0)
	for _, r := range rows {
		_, _ = fmt.Fprintln(w, r)
	}
	_ = w.Flush()
	return sb.String()
}
