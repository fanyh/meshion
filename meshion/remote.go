package meshion

import (
	"sync/atomic"
	"time"
)

var remote atomic.Pointer[RemoteHook]

// RemoteHook 签名里除 node 外无集群概念;RSend/RCall 判空后函数直调,不经消息。
type RemoteHook struct {
	Send func(node string, target any, msg any) error
	Call func(node string, target any, msg any, timeout time.Duration) (any, error)
}

func EnableRemote(h RemoteHook) {
	remote.Store(&h)
}
