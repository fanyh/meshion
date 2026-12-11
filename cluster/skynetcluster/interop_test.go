package skynetcluster

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/fanyh/meshion/cluster"
	"github.com/fanyh/meshion/meshion"
)

func TestMain(m *testing.M) {
	meshion.Start(nil, nil)
	go func() {
		code := m.Run()
		if h, ok := meshion.Query("clusterd"); ok {
			done := meshion.Done(h)
			meshion.Kill(h)
			<-done
		}
		os.Exit(code)
	}()
	meshion.Run()
}

var interopListen string

func interopGoAddress(t *testing.T) string {
	if interopListen == "" {
		interopListen = interopAddress(t)
	}
	return interopListen
}

type interopEcho struct {
	meshion.ActorBase
	events chan Args
}

func (a *interopEcho) OnInit() error { return nil }
func (a *interopEcho) OnMessage(m *meshion.Message) {
	args := m.Msg.(Args)
	switch args[0] {
	case "echo":
		m.Ret(Args(args[1:]), nil)
	case "fail":
		m.Ret(nil, errors.New("go failure"))
	case "push", "done":
		a.events <- args
	}
}

func interopAddress(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func interopKill(t *testing.T, h meshion.Handle) {
	t.Helper()
	done := meshion.Done(h)
	meshion.Kill(h)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Errorf("interop actor %d did not release", h)
	}
}

func startInteropCluster(t *testing.T, addr string, nodes cluster.Address) {
	t.Helper()
	if _, ok := meshion.Query("clusterd"); !ok {
		if err := cluster.Start(map[string]any{"cluster_listen": addr, "cluster_nodes": nodes}, Protocol); err != nil {
			t.Fatal(err)
		}
	} else if err := cluster.Reload(nodes); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for node := range nodes {
			if sender, exists := meshion.Query("cluster:" + node); exists {
				interopKill(t, sender)
			}
		}
		if err := cluster.Reload(cluster.Address{}); err != nil {
			t.Error(err)
		}
	})
}

func TestSkynetGoToGoLoopback(t *testing.T) {
	addr, node, alias := interopGoAddress(t), "skynet-go-loopback", "skynet_go_echo"
	echo := &interopEcho{events: make(chan Args, 4)}
	eh, err := meshion.New(echo)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { interopKill(t, eh) })
	if err := meshion.Alias(eh, alias); err != nil {
		t.Fatal(err)
	}
	startInteropCluster(t, addr, cluster.Address{node: addr})
	group := echo.Request(
		meshion.RequestItem{Target: eh, Msg: Args{"echo", "local-batch"}},
		meshion.RequestItem{Target: eh, Msg: Args{"echo", "second-local-batch"}},
	)
	batchCount := 0
	for i, result := range group.Select(3 * time.Second) {
		want := Args{"second-local-batch"}
		if i == 0 {
			want = Args{"local-batch"}
		}
		if result.Err != nil || !reflect.DeepEqual(result.Val, want) {
			t.Fatalf("local request group: [%d] %+v", i, result)
		}
		batchCount++
	}
	if batchCount != 2 || group.Err() != nil {
		t.Fatalf("request group incomplete: %d %v", batchCount, group.Err())
	}
	for _, text := range []string{"go-to-go", strings.Repeat("x", 100000)} {
		want := Args{text, int64(42), true}
		value, err := echo.RCall(node, alias, Args{"echo", text, int64(42), true}, 3*time.Second)
		if err != nil || !reflect.DeepEqual(value, want) {
			t.Fatalf("Go<->Go Skynet protocol failed: size=%d err=%v", len(text), err)
		}
	}
	if err := echo.RSend(node, alias, Args{"push", "go-push"}); err != nil {
		t.Fatal(err)
	}
	select {
	case args := <-echo.events:
		if !reflect.DeepEqual(args, Args{"push", "go-push"}) {
			t.Fatalf("Go<->Go push mismatch: %v", args)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Go<->Go push did not arrive")
	}
}

// Optional real Skynet process test; set MESHION_SKYNET_ROOT to a built
// cloudwu/skynet checkout (skynet, cservice, luaclib). Assets live in t.TempDir.
func TestNativeSkynetInterop(t *testing.T) {
	root := os.Getenv("MESHION_SKYNET_ROOT")
	if root == "" {
		t.Skip("set MESHION_SKYNET_ROOT to test against a real Skynet node")
	}
	goAddr, nativeAddr := interopGoAddress(t), interopAddress(t)
	echo := &interopEcho{events: make(chan Args, 16)}
	eh, err := meshion.New(echo)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { interopKill(t, eh) })
	if err := meshion.Alias(eh, "interop_echo"); err != nil {
		t.Fatal(err)
	}
	startInteropCluster(t, goAddr, cluster.Address{"native-interop": nativeAddr})
	dir := t.TempDir()
	ready := filepath.Join(dir, "ready")
	_, port, _ := net.SplitHostPort(nativeAddr)
	assets, err := filepath.Abs("testdata")
	if err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "config.lua")
	configText := fmt.Sprintf(`thread = 2
harbor = 0
logger = nil
start = "skynetinterop"
bootstrap = "snlua bootstrap"
luaservice = %q
lualoader = %q
lua_path = %q
lua_cpath = %q
cpath = %q
interop_go = %q
interop_port = %q
interop_ready = %q
`, assets+"/?.lua;"+root+"/service/?.lua", root+"/lualib/loader.lua",
		root+"/lualib/?.lua;"+root+"/lualib/?/init.lua", root+"/luaclib/?.so", root+"/cservice/?.so", goAddr, port, ready)
	if err := os.WriteFile(configPath, []byte(configText), 0600); err != nil {
		t.Fatal(err)
	}
	logFile, err := os.Create(filepath.Join(dir, "skynet.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = logFile.Close() })
	cmd := exec.Command(filepath.Join(root, "skynet"), configPath)
	cmd.Dir, cmd.Stdout, cmd.Stderr = root, logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	processDone := make(chan error, 1)
	go func() { processDone <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		select {
		case <-processDone:
		case <-time.After(3 * time.Second):
			t.Error("native Skynet process did not stop")
		}
	})
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(deadline) {
			log, _ := os.ReadFile(logFile.Name())
			t.Fatalf("Skynet not ready: %s", log)
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, target := range []string{".meshion_interop", "@meshion_interop"} {
		for _, text := range []string{"go", strings.Repeat("g", 100000)} {
			want := Args{text, int64(42), true}
			v, err := echo.RCall("native-interop", target, Args{"echo", text, int64(42), true}, 3*time.Second)
			if err != nil || !reflect.DeepEqual(v, want) {
				t.Fatalf("Go->Skynet echo target=%s size=%d: err=%v", target, len(text), err)
			}
		}
	}
	queried, err := echo.RCall("native-interop", meshion.Handle(0), Args{"meshion_interop"}, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	nativeHandle := meshion.Handle(queried.(Args)[0].(int64))
	if v, err := echo.RCall("native-interop", nativeHandle, Args{"echo", "by-handle"}, 3*time.Second); err != nil || !reflect.DeepEqual(v, Args{"by-handle"}) {
		t.Fatalf("Go->Skynet query/handle call failed: %v", err)
	}
	if _, err := echo.RCall("native-interop", ".meshion_interop", Args{"fail"}, 3*time.Second); err == nil {
		t.Fatalf("native error missing: %v", err)
	}
	for _, text := range []string{"go-push", strings.Repeat("g", 100000)} {
		if err := echo.RSend("native-interop", ".meshion_interop", Args{"push", text}); err != nil {
			t.Fatal(err)
		}
	}
	seen, nativeDone := make(map[string]bool), false
	timeout := time.After(10 * time.Second)
	for len(seen) < 4 || !nativeDone {
		select {
		case args := <-echo.events:
			if args[0] == "done" {
				nativeDone = true
				if args[1] != true {
					t.Fatalf("Skynet->Go assertions failed: %v", args[2])
				}
			} else {
				seen[args[1].(string)] = true
			}
		case <-timeout:
			log, _ := os.ReadFile(logFile.Name())
			t.Fatalf("bidirectional push/call incomplete, pushes=%d done=%v: %s", len(seen), nativeDone, log)
		}
	}
}
