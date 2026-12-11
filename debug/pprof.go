package debug

import (
	"fmt"
	"net"
	"net/http"
	netpprof "net/http/pprof"
	"time"

	"github.com/fanyh/meshion/meshion"
)

func startPprof(addr string) (*http.Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", netpprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", netpprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", netpprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", netpprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", netpprof.Trace)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	meshion.Fork(func() { _ = srv.Serve(ln) })
	return srv, nil
}

func pprofUsage(addr string) string {
	if addr == "" {
		return "pprof 未开(Cfg.Pprof 为空)"
	}
	return fmt.Sprintf(`端点  http://%s/debug/pprof/{profile,heap,goroutine,mutex,block,trace}
CPU   curl -o cpu.pb.gz 'http://%s/debug/pprof/profile?seconds=30'
火焰图 go tool pprof -http=:6060 cpu.pb.gz   (VIEW → Flame Graph)
归因  go tool pprof -tagfocus=handle=123 cpu.pb.gz`, addr, addr)
}
