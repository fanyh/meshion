# Cluster 通信协议接口

`cluster.Start(config, protocol)` 显式选择整套通信协议，`nil` 使用 `GobProtocol`：

```go
cluster.Start(config, cluster.GobProtocol)      // I4 + Gob
cluster.Start(config, skynetcluster.Protocol)   // Skynet 原生包格式
cluster.Start(config, MyProtocol{})             // 业务实现 cluster.Protocol
```

入站/出站统一使用选定协议，不按节点混用，不支持热切换。
Start 同步注册 clusterd；成功后进程级一次性，重复返回 `ErrAlreadyStarted`，失败可重试。
`Reload/Upsert/Remove` 只改地址表，不创建、不重建 clusterd；未启动或已退出时返回 `ErrNoService`。

## 请求与等待

`Call(target, msg, timeout)` / `RCall(node, target, msg, timeout)` 与 Send 同一条投递路，差异只有 session：

- `timeout > 0`：预算随请求过线，对端到期代答 `codeTimeout`。
- `timeout <= 0`：不限时，等回包或死亡清算。

超时不取消远端执行；本地号立碑占用、永不复用，迟到回包作死信。
`Request(specs...)` / `ActorBase.Request` 批量集合只服务本地 actor，没有跨节点批量。
Gob 请求携 Timeout；Skynet 原生包头没有该字段，其 pending 活到回包或断线。

## Protocol

```go
type Protocol interface {
	ListenFramer() socket.Framer
	ConnectFramer() socket.Framer
	EncodeRequest(Request) ([]byte, error)
	EncodeResponse(Response) ([]byte, error)
	NewRequestDecoder() func([]byte) (*Request, error)
	NewResponseDecoder() func([]byte) (*Response, error)
}
```

decoder 每连接独立，只在所属 actor 串行域执行；返回 `(nil, nil)` 表示控制帧或分片尚未完整。
`NameQuery` 是协议可用的控制请求：按本地 Alias 查 handle，回包值为 `int64`。

## 独立协议实现

Skynet 的包格式、codec 与兼容测试见 [skynetcluster](skynetcluster/README.md)。
父包不导入子包，不提供 `cluster.SkynetProtocol` 之类的转导出。

## 业务限长

I4 只受 uint32 长度头和平台 int 约束，无内置业务上限。业务可嵌入现有协议替换 socket 方言：

```go
type LimitedGob struct{ cluster.Protocol }

func (LimitedGob) ListenFramer() socket.Framer  { return MyLimitedI4{} }
func (LimitedGob) ConnectFramer() socket.Framer { return MyLimitedI4{} }

cluster.Start(config, LimitedGob{cluster.GobProtocol})
```

`MyLimitedI4` 在读长度头后、分配载荷前校验，`WriteFrame` 同样校验。
Framer 限长/编码错误原样返回调用方，只有连接不存在映射为 `ErrNoService`。
decoder 返回 error 时关闭连接；`(nil, nil)` 不关闭。
