# Skynet cluster 协议

实现 `lua-cluster.c` 包格式、分包/重组与 `lua-seri.c` codec。
依赖方向 `cluster/skynetcluster → cluster`，父包不导入或转导出本包。

```go
import "github.com/fanyh/meshion/cluster/skynetcluster"

config := map[string]any{
    "cluster_node":   "go-node",
    "cluster_listen": "127.0.0.1:9000",
    "cluster_nodes":  map[string]string{"lua-node": "127.0.0.1:9001"},
}
cluster.Start(config, skynetcluster.Protocol)
```

所有入站/出站统一使用选定协议，对端监听口必须使用相同模式。
不自动探测、不按节点混用、不对已有连接热切换。
纯 Go 集群用 `cluster.GobProtocol`，混合集群统一用本包；地址/拓扑仍由配置与 `Reload/Upsert/Remove` 管理。

## 包格式

- 2 字节大端物理帧长度；包内地址/session 为小端 uint32。
- 支持 handle、普通字符串地址及 `@name` 注册名；入站 `@name` 与名字查询对应 actor Alias。
- 支持请求、push、成功/错误回包，以及约 32 KiB 分片与按 session 重组；完整消息一次入队。
- 不设额外完整消息上限；长度字段为 uint32，实际能力还取决于平台与对端。
- trace 控制帧识别后忽略，不向 Meshion 传播分布式 trace。

## 业务载荷

Gob 模式直接使用已注册的 Go 类型；Skynet 模式不隐式把 struct 转成 map：

```go
value, err := actor.RCall("lua-node", ".echo", skynetcluster.Args{"echo", "hello", int64(42)})
values := value.(skynetcluster.Args) // Lua 的多返回值；单返回值也是 Args
actor.RSend("lua-node", ".echo", skynetcluster.Args{"notify", "hello"})
```

`Args` 表示多参数/多返回值；单个 table 参数写 `Args{[]any{...}}` 或 `Args{map[string]any{...}}`。
支持 nil、bool、整数、浮点、字符串、`[]byte`、数组及 table。
Lua 整数统一解为 int64；无法表示为有符号整数的 uint64 返回错误；NaN 编码返回错误。
纯字符串 key 的 table 解为 `map[string]any`，其它标量 key 解为 `map[any]any`；
array/hash 混用返回 `skynetcluster.Table{Array, Hash}`。不支持 Go struct、跨进程指针与 table key。

## 超时与错误

`Call/RCall` 的 timeout 语义与 Gob 一致：`> 0` 预算，`<= 0` 不限时。
Skynet 原生包头没有 Timeout 字段，该协议下 pending 活到回包或断线；远端执行预算需由业务参数约定。
Skynet 错误回包是文本，不能保留 `errors.Is` 的框架哨兵身份；迟到回包丢弃，连接继续服务其它请求。

## 限长与测试

业务限长的做法见 [父包 README](../README.md)。
常规测试覆盖 Gob 回归、Skynet 小包/分包、交错 session、错误包、坏片段与自定义限长模式。
用已编译的 cloudwu/skynet 跑真实 Go↔Lua 双向测试：

```sh
MESHION_SKYNET_ROOT=/path/to/skynet go test -race -run TestNativeSkynetInterop ./cluster/skynetcluster
```

覆盖双向 Call/Send、10 万字节大包、混合 table、错误、注册名及名字查询/handle 寻址。
