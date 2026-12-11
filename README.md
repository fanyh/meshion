# meshion

**中文** | [English](README.en.md)

Go 的 actor 框架内核。机制原型是云风的 [skynet](https://github.com/cloudwu/skynet),但按 Go 的形态重新取舍:没有 C/Lua 边界,没有 Type 裸串,没有全局注册表。

适合游戏服务端、网关、长连接服务这类"大量有状态实体 + 消息驱动"的场景。内核只有一个包,依赖仅 `gopkg.in/yaml.v3`(config 包用)。

## 特性

- **每个 actor 一个串行域**:单 goroutine 依序处理消息,actor 字段无需加锁。
- **无界信箱**:`Send` / `Call` 投递永不阻塞、永不丢;堆积靠水位日志观测,丢弃策略交给业务。
- **消息即 Go 类型**:在 `OnMessage` 里 `switch msg.Msg.(type)` 路由,`msg.Ret(val, err)` 回包。
- **失败一律返回值**:框架运行期从不 panic;actor 里的 panic 被 recover 并代答 `ErrCallFailed`;actor 退出时清算所有在途请求,不会 hang。
- **同步请求带预算**:`Call(target, msg, timeout)` 与 `Send` 同一条投递路;超时后迟到的回包按死信处理。`Request(specs...)` 一次发多个、按完成序收。
- **内核零时钟**:定时由业务自己给自己 `Send`;需要调度结构用配套的 [`timer`](timer/)(多级刻度表 Queue、分层时间轮 Wheel)。
- **卫星包按需取用**:socket、gate、cluster、debug 都只依赖内核,内核不认识它们。

## 快速开始

需要 Go 1.27+。

```sh
go get github.com/fanyh/meshion
```

```go
type pong struct{ meshion.ActorBase }

func (a *pong) OnInit() error { return nil }

func (a *pong) OnMessage(msg *meshion.Message) {
	switch v := msg.Msg.(type) {
	case string:
		msg.Ret("pong:"+v, nil)
	}
}

type boot struct{ meshion.ActorBase }

func (b *boot) OnInit() error {
	pid, err := meshion.New(&pong{})
	if err != nil {
		return err
	}
	val, err := b.Call(pid, "hi", time.Second)
	fmt.Println(val, err) // pong:hi <nil>
	return nil
}

func main() {
	if err := meshion.Start(nil, &boot{}); err != nil {
		log.Fatal(err)
	}
	meshion.Run() // 阻塞到 SIGTERM 或 meshion.Close(),等所有 actor 释放完
}
```

完整示例:

```sh
go run ./examples/ping   # Send / Call / 定时 / 优雅退出
go run ./examples/node   # cluster + gate 装配;另开终端: printf '\x00\x07node2hi' | nc 127.0.0.1 8001
```

## 包一览

| 包 | 职责 |
|---|---|
| [`meshion`](meshion/) | 内核:actor、mq、寻址与别名、Call/Request、启动与收尾 |
| [`socket`](socket/) | 单例 socket server:事件回创建者的 `OnSocket`,Framer 分帧,批量写 |
| [`gate`](gate/) | 网关 actor:新连接的帧转投 Watchdog,`Bind` 把连接移交给业务 actor |
| [`cluster`](cluster/) | 跨节点 `RSend` / `RCall`;协议可选 Gob、skynet 原生包格式或自定义 |
| [`debug`](debug/) | 调试台:`nc` 上去敲 `list` / `stat` / `top` / `kill` / `dump`,外加 pprof 端点 |
| [`timer`](timer/) | 定时结构库:Queue、Wheel,纯数据结构,不认钟 |
| [`config`](config/) | yaml 读成 map |

## 性能

AMD Ryzen 5 5600X(4 核 VM)、Go 1.27、`go test -bench`,单次结果,仅供量级参考:

| 场景 | 耗时 | 分配 |
|---|---|---|
| `Send`(按 handle) | 105 ns/op | 66 B, 1 allocs |
| `Send`(按别名) | 114 ns/op | 54 B, 1 allocs |
| Send→处理→回信号 往返(单 actor) | 586 ns/op | 32 B, 1 allocs |
| `Call` 往返 | 736 ns/op | 176 B, 3 allocs |
| `Call` 带超时 | 1.3 µs/op | 424 B, 6 allocs |
| `Call` 4 路并发打同一 actor | 753 ns/op | 176 B, 3 allocs |
| `New` + `Kill` 一个 actor | 3.3 µs/op | 984 B, 17 allocs |
| gate 回显(TCP 往返,4 路并发) | 9.6 µs/op | 272 B, 13 allocs |
| timer.Queue 武装+移除一个定时 | 15 ns/op | 0 allocs |
| timer.Queue 空转一帧 | 6 ns/op | 0 allocs |

`Send` 是投递入队的耗时;mq 无界,生产快于消费时堆积由水位日志提示。复现:`make bench`。

## 文档

机制说明在 [wiki/](wiki/):

- [layout](wiki/layout.md):目录与依赖方向
- [kernel](wiki/kernel.md):生命周期、Message、mq、Call
- [socket](wiki/socket.md)、[gate](wiki/gate.md)、[cluster](wiki/cluster.md)、[debug](wiki/debug.md)、[timer](wiki/timer.md)
- [panic](wiki/panic.md):框架的 panic 纪律

跨节点细节见 [cluster/README.md](cluster/README.md) 和 [cluster/skynetcluster/README.md](cluster/skynetcluster/README.md)。

## 开发

```sh
make ci      # vet + errcheck + staticcheck + go test -race
make bench   # 内核热路径、gate、timer 基准
make build   # 编译 examples 到 bin/
```

需要 Go 1.27。贡献约定见 [AGENTS.md](AGENTS.md)。

## License

[MIT](LICENSE)

## 致谢

[skynet](https://github.com/cloudwu/skynet)、[proto.actor](https://github.com/asynkron/protoactor-go)、[cherry](https://github.com/ztellab/cherry)、[leaf](https://github.com/name5566/leaf)、[goscon](https://github.com/ejoy/goscon)。
