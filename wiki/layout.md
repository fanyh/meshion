# 布局与依赖

## 项目

- Go actor 框架内核,机制原型 skynet。
- 内核单包 `meshion/`,状态是包级全局;业务只 import 它。

## 目录索引

### 源代码
- `meshion/` - 内核
  - `meshion.go` - 门面:Start/New/Send/Call/SendSignal/Kill/Close/Run/Fork
  - `handle.go` - Handle、寻址表、Alias/Query/Done
  - `actor.go` - Actor 接口 + ActorBase
  - `message.go` - Message、Ret、Signal、SocketEvent
  - `proc.go` - proc、loop、sessions
  - `mq.go` - 无界队列
  - `request.go` - Request/Select
  - `remote.go` - RemoteHook、EnableRemote
  - `monitor.go` - endless 检测
  - `debug.go` - Stats、goroutine handle 标签
  - `errors.go` - Err* 哨兵
- `socket/` - socket server
- `cluster/` - 跨节点
  - `skynetcluster/` - skynet 协议实现
- `gate/` - 网关 actor
- `debug/` - telnet 命令台、pprof 端点
- `config/` - yaml 读取
- `timer/` - 定时结构库(Queue、Wheel),不认钟

### 示例与测试
- `examples/ping/` - 最小收发
- `examples/node/` - 多 actor 编排
- `test/` - 外部黑盒

### 其他
- `bin/` - `make build` 产物,gitignore
- `docs/` - 讨论暂存,gitignore,不作事实依据
- `wiki/` - 本目录

## 依赖方向

- `meshion` ← `socket` ← `gate`、`cluster`、`debug`
- 内核不认识卫星,唯一插槽 `EnableRemote`(见 kernel.md)。
