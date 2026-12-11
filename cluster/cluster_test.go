package cluster_test

import (
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/fanyh/meshion/cluster"
	"github.com/fanyh/meshion/meshion"
)

// 跨节点回环：本进程既是发起方也是接收方（node "self" 指向自己的监听地址），
type ping struct{ Text string }

type pong struct{ Text string }

type note struct{ Text string }

type boom struct{}

func init() { cluster.Register(ping{}, pong{}, note{}, boom{}) }

var errBiz = errors.New("业务拒绝")

type echo struct {
	meshion.ActorBase
	notes chan string
}

func (e *echo) OnInit() error { return nil }

func (e *echo) OnMessage(msg *meshion.Message) {
	switch v := msg.Msg.(type) {
	case ping:
		msg.Ret(pong{Text: "pong:" + v.Text}, nil)
	case boom:
		msg.Ret(nil, errBiz)
	case note:
		e.notes <- v.Text
	}
}

type caller struct {
	meshion.ActorBase
}

func (c *caller) OnInit() error { return nil }

func TestMain(m *testing.M) {
	meshion.Start(nil, nil)
	go func() { os.Exit(m.Run()) }()
	meshion.Run()
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func TestClusterLoopback(t *testing.T) {
	addr := freeAddr(t)
	if err := cluster.Start(map[string]any{
		"cluster_node":   "self",
		"cluster_listen": addr,
		"cluster_nodes":  map[string]any{"self": addr},
	}, nil); err != nil {
		t.Fatalf("cluster.Start: %v", err)
	}

	srv := &echo{notes: make(chan string, 4)}
	h, err := meshion.New(srv)
	if err != nil {
		t.Fatal(err)
	}
	if err := meshion.Alias(h, "echo"); err != nil {
		t.Fatal(err)
	}
	c := &caller{}
	if _, err := meshion.New(c); err != nil {
		t.Fatal(err)
	}

	t.Run("RCall 按 alias 直达", func(t *testing.T) {
		val, err := c.RCall("self", "echo", ping{Text: "hi"}, 3*time.Second)
		if err != nil {
			t.Fatalf("RCall: %v", err)
		}
		if got, ok := val.(pong); !ok || got.Text != "pong:hi" {
			t.Fatalf("RCall val = %#v", val)
		}
	})

	t.Run("RCall 按 Handle 直达", func(t *testing.T) {
		val, err := c.RCall("self", h, ping{Text: "byhandle"}, 3*time.Second)
		if err != nil {
			t.Fatalf("RCall: %v", err)
		}
		if got, _ := val.(pong); got.Text != "pong:byhandle" {
			t.Fatalf("RCall val = %#v", val)
		}
	})

	t.Run("业务 errcode 过线走文本通道", func(t *testing.T) {
		_, err := c.RCall("self", "echo", boom{}, 3*time.Second)
		if err == nil || err.Error() != "cluster: remote: 业务拒绝" {
			t.Fatalf("RCall err = %v", err)
		}
	})

	t.Run("对端收件人不在 = ErrNoService", func(t *testing.T) {
		_, err := c.RCall("self", "nobody", ping{}, 3*time.Second)
		if !errors.Is(err, meshion.ErrNoService) {
			t.Fatalf("RCall err = %v, want ErrNoService", err)
		}
	})

	t.Run("地址表里没有的节点 = ErrNoService", func(t *testing.T) {
		if _, err := c.RCall("ghost", "echo", ping{}, 3*time.Second); !errors.Is(err, meshion.ErrNoService) {
			t.Fatalf("RCall err = %v, want ErrNoService", err)
		}
		if err := c.RSend("ghost", "echo", note{}); !errors.Is(err, meshion.ErrNoService) {
			t.Fatalf("RSend err = %v, want ErrNoService", err)
		}
	})

	t.Run("RSend 单向过线", func(t *testing.T) {
		if err := c.RSend("self", "echo", note{Text: "push"}); err != nil {
			t.Fatalf("RSend: %v", err)
		}
		select {
		case got := <-srv.notes:
			if got != "push" {
				t.Fatalf("note = %q", got)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("RSend 没到")
		}
	})

	t.Run("两条入站连接各配一个 agent", func(t *testing.T) {
		if err := cluster.Upsert("self2", addr); err != nil {
			t.Fatal(err)
		}
		val, err := c.RCall("self2", "echo", ping{Text: "two"}, 3*time.Second)
		if err != nil {
			t.Fatalf("RCall self2: %v", err)
		}
		if got, _ := val.(pong); got.Text != "pong:two" {
			t.Fatalf("self2 val = %#v", val)
		}
		if _, err := c.RCall("self", "echo", ping{Text: "one"}, 3*time.Second); err != nil {
			t.Fatalf("RCall self: %v", err)
		}
	})

	t.Run("sender 死后 miss 自动重建", func(t *testing.T) {
		sh, ok := meshion.Query("cluster:self")
		if !ok {
			t.Fatal("热路径应已绑好 alias cluster:self")
		}
		meshion.Kill(sh)
		for i := 0; ; i++ {
			if _, ok := meshion.Query("cluster:self"); !ok {
				break
			}
			if i > 300 {
				t.Fatal("Kill 后 sender 的 alias 未释放")
			}
			time.Sleep(10 * time.Millisecond)
		}
		val, err := c.RCall("self", "echo", ping{Text: "again"}, 3*time.Second)
		if err != nil {
			t.Fatalf("重建后 RCall: %v", err)
		}
		if got, _ := val.(pong); got.Text != "pong:again" {
			t.Fatalf("重建后 val = %#v", val)
		}
	})

	t.Run("Upsert 改址即换实例", func(t *testing.T) {
		before, _ := meshion.Query("cluster:self")
		if err := cluster.Upsert("self", addr); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
		if now, _ := meshion.Query("cluster:self"); now != before {
			t.Fatalf("同址 Upsert 不该换实例: %d → %d", before, now)
		}
		if err := cluster.Remove("self"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
		if _, err := c.RCall("self", "echo", ping{}, 3*time.Second); !errors.Is(err, meshion.ErrNoService) {
			t.Fatalf("Remove 后 RCall = %v, want ErrNoService", err)
		}
		if err := cluster.Reload(cluster.Address{"self": addr}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.RCall("self", "echo", ping{Text: "back"}, 3*time.Second); err != nil {
			t.Fatalf("Reload 后 RCall: %v", err)
		}
	})
}
