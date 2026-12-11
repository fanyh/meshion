// Package cluster 跨节点通信:远程只有实名,协议可插拔(默认 Gob)。
package cluster

import (
	"errors"
	"fmt"
	"log"
	"os"
	"sync/atomic"
	"time"

	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

const (
	clusterdAlias  = "clusterd"
	senderPrefix   = "cluster:"
	confirmTimeout = 5 * time.Second
)

var Logger = log.New(os.Stderr, "[cluster]", log.LstdFlags|log.Lmsgprefix|log.Lshortfile)

// 0=未启动,1=装配中,2=成功启动;成功后一次性。
var startState atomic.Uint32

var ErrAlreadyStarted = errors.New("cluster: already started or starting")

type Address map[string]string

type config struct {
	node     string
	listen   string
	sock     socket.Config
	protocol Protocol
}

func Start(cfg map[string]any, protocol Protocol) error {
	if !startState.CompareAndSwap(0, 1) {
		return ErrAlreadyStarted
	}
	defer func() {
		if startState.Load() == 1 {
			startState.Store(0)
		}
	}()
	if protocol == nil {
		protocol = GobProtocol
	}
	c := &clusterd{cfg: config{
		node:     cfgString(cfg, "cluster_node"),
		listen:   cfgString(cfg, "cluster_listen"),
		sock:     socket.Config{},
		protocol: protocol,
	}, addrs: Address{}}
	c.reload(toAddress(cfg["cluster_nodes"]))
	h, err := meshion.New(c)
	if err != nil {
		return err
	}
	if err := meshion.Alias(h, clusterdAlias); err != nil {
		done := meshion.Done(h)
		meshion.Kill(h)
		<-done
		return err
	}
	meshion.EnableRemote(meshion.RemoteHook{Send: remoteSend, Call: remoteCall})
	startState.Store(2)
	return nil
}

func Reload(addr Address) error {
	_, err := meshion.Call(clusterdAlias, address(addr), confirmTimeout)
	return err
}

func Upsert(node, addr string) error {
	return meshion.Send(clusterdAlias, upsertNode{node: node, addr: addr})
}

func Remove(node string) error {
	return meshion.Send(clusterdAlias, removeNode{node: node})
}

func remoteSend(node string, target any, msg any) error {
	h, err := resolveSender(node)
	if err != nil {
		return err
	}
	return meshion.Send(h, posting{target: target, msg: msg})
}

func remoteCall(node string, target any, msg any, timeout time.Duration) (any, error) {
	h, err := resolveSender(node)
	if err != nil {
		return nil, err
	}
	return meshion.Call(h, routing{target: target, msg: msg, timeout: timeout}, timeout)
}

func resolveSender(node string) (meshion.Handle, error) {
	if h, ok := meshion.Query(senderPrefix + node); ok {
		return h, nil
	}
	v, err := meshion.Call(clusterdAlias, getSender{node: node}, confirmTimeout)
	if err != nil {
		return 0, err
	}
	h, ok := v.(meshion.Handle)
	if !ok {
		Logger.Printf(" getSender 回了 %T, 按寻址失败处理: node=%s", v, node)
		return 0, meshion.ErrNoService
	}
	return h, nil
}

func toAddress(v any) Address {
	switch m := v.(type) {
	case nil:
		return Address{}
	case Address:
		return m
	case map[string]string:
		return Address(m)
	case map[string]any:
		addr := make(Address, len(m))
		for node, a := range m {
			s, ok := a.(string)
			if !ok {
				panic(fmt.Sprintf("[cluster][cfg] cluster_nodes[%s] 须为 string, 得到 %T", node, a))
			}
			addr[node] = s
		}
		return addr
	default:
		panic(fmt.Sprintf("[cluster][cfg] cluster_nodes 须为 map, 得到 %T", v))
	}
}

func cfgString(cfg map[string]any, key string) string {
	v, ok := cfg[key]
	if !ok {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		panic(fmt.Sprintf("[cluster][cfg] %s 须为 string, 得到 %T", key, v))
	}
	return s
}
