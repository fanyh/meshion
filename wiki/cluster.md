# cluster

跨节点通信,经 `EnableRemote` 接入内核;远程只有实名。机制见 `cluster/README.md`,skynet 协议见 `cluster/skynetcluster/README.md`。

## 文件

- `cluster.go` - Start/Reload/Upsert/Remove,远程 Send/Call 入口
- `clusterd.go` - 服务 actor:监听、地址表、管理 agent 与 sender
- `agent.go` - 入站连接:解码请求,本地投递,回包
- `sender.go` - 出站连接:每节点一个,编码请求,按 session 配对回包
- `protocol.go` - Protocol 接口、GobProtocol
- `wire.go` - Request/Response 结构
- `skynetcluster/` - skynet 协议实现

## 要点

- `Start(cfg, protocol)` 进程级一次性,nil 即 `GobProtocol`;重复返回 `ErrAlreadyStarted`,失败可重试。
- cfg 键:`cluster_node`、`cluster_listen`、`cluster_nodes`。
- `Reload/Upsert/Remove` 只改地址表。
- clusterd 退出时销毁全部 agent。
