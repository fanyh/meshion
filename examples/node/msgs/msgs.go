// Package msgs 跨节点消息的共享定义,import 即注册。
// gob 标记 = 短包名.类型名,须全工程唯一;别叫 msg,会被 OnMessage 的参数名遮蔽。
package msgs

import "github.com/fanyh/meshion/cluster"

type Chat struct {
	From string
	Text string
}

func init() {
	cluster.Register(Chat{})
}
