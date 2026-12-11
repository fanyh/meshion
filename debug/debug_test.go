package debug_test

import (
	"bufio"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/fanyh/meshion/debug"
	"github.com/fanyh/meshion/meshion"
)

func TestMain(m *testing.M) {
	meshion.Start(nil, nil)
	go func() { os.Exit(m.Run()) }()
	meshion.Run()
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

type victim struct {
	meshion.ActorBase
	released chan struct{}
}

func (v *victim) OnInit() error              { return nil }
func (v *victim) OnMessage(*meshion.Message) {}
func (v *victim) OnRelease() error {
	close(v.released)
	return nil
}

func newConsole(t *testing.T) (console, pprof string) {
	t.Helper()
	console, pprof = freePort(t), freePort(t)
	h, err := meshion.New(&debug.Console{Cfg: debug.Config{Console: console, Pprof: pprof}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { meshion.Kill(h) })
	return console, pprof
}

type term struct {
	t  *testing.T
	nc net.Conn
	r  *bufio.Reader
}

func dial(t *testing.T, addr string) *term {
	t.Helper()
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	return &term{t: t, nc: nc, r: bufio.NewReader(nc)}
}

func (c *term) cmd(s string) string {
	c.t.Helper()
	if _, err := c.nc.Write([]byte(s + "\n")); err != nil {
		c.t.Fatal(err)
	}
	var sb strings.Builder
	for {
		line, err := c.r.ReadString('\n')
		if err != nil {
			c.t.Fatalf("读回应中断: %v", err)
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "." {
			return sb.String()
		}
		sb.WriteString(line + "\n")
	}
}

func TestConsoleCommands(t *testing.T) {
	addr, _ := newConsole(t)
	c := dial(t, addr)

	if out := c.cmd("help"); !strings.Contains(out, "kill") || !strings.Contains(out, "top") {
		t.Fatalf("help 缺命令清单: %q", out)
	}
	if out := c.cmd("list"); !strings.Contains(out, "handle") {
		t.Fatalf("list 缺表头: %q", out)
	}
	if out := c.cmd("stat"); !strings.Contains(out, "mq") || !strings.Contains(out, "served") {
		t.Fatalf("stat 缺运行列: %q", out)
	}
	if out := c.cmd("stat 99999"); out != "查无此 handle\n" {
		t.Fatalf("stat 过滤应报查无: %q", out)
	}
	if out := c.cmd("nosuchcmd"); !strings.Contains(out, "未知命令") {
		t.Fatalf("未知命令应留痕: %q", out)
	}
	if out := c.cmd("pprof"); !strings.Contains(out, "Flame Graph") {
		t.Fatalf("pprof 应给火焰图用法: %q", out)
	}
}

func TestConsoleKillAndStat(t *testing.T) {
	addr, _ := newConsole(t)
	v := &victim{released: make(chan struct{})}
	vh, err := meshion.New(v)
	if err != nil {
		t.Fatal(err)
	}

	c := dial(t, addr)
	out := c.cmd("stat " + strconv.FormatUint(uint64(vh), 10))
	if !strings.Contains(out, "handle") {
		t.Fatalf("stat <handle> 应有一行: %q", out)
	}
	c.cmd("kill " + strconv.FormatUint(uint64(vh), 10))
	select {
	case <-v.released:
	case <-time.After(3 * time.Second):
		t.Fatal("kill 未生效(OnRelease 未跑)")
	}
}

func TestConsoleTop(t *testing.T) {
	addr, _ := newConsole(t)
	c := dial(t, addr)
	out := c.cmd("top") // After 1s 出榜:响应在回调里回写,命令本身即时返回需要二读
	_ = out
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if lines := readAvail(c); strings.Contains(lines, "qps") {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("top 未在 5s 内出榜")
}

func readAvail(c *term) string {
	var sb strings.Builder
	for {
		line, err := c.r.ReadString('\n')
		if err != nil {
			return sb.String()
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "." {
			return sb.String()
		}
		sb.WriteString(line + "\n")
	}
}

func TestPprofEndpoints(t *testing.T) {
	_, pprof := newConsole(t)
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/goroutine"} {
		resp, err := http.Get("http://" + pprof + path)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s = %d", path, resp.StatusCode)
		}
	}
}

func TestPprofListenError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if h, err := meshion.New(&debug.Console{Cfg: debug.Config{Pprof: ln.Addr().String()}}); err == nil {
		meshion.Kill(h)
		t.Fatal("pprof 端口被占用时 OnInit 应返回错误")
	}
}
