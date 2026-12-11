# meshion

[中文](README.md) | **English**

A kernel for building actor-based services in Go. Its mechanics are modelled on Cloud Wu's [skynet](https://github.com/cloudwu/skynet), re-fitted to Go: no C/Lua boundary, no stringly-typed message kinds, no global registry.

Aimed at game servers, gateways and long-connection services: lots of stateful entities driven by messages. The kernel is a single package; the only third-party dependency is `gopkg.in/yaml.v3` (used by `config`).

## Features

- **One serial domain per actor**: a single goroutine handles messages in order, so actor fields need no locks.
- **Unbounded mailbox**: `Send` / `Call` never block and never drop. Backlog is surfaced through watermark logs; drop policy is left to the application.
- **Messages are Go types**: route with `switch msg.Msg.(type)` in `OnMessage`, reply with `msg.Ret(val, err)`.
- **Failures are return values**: the framework never panics at runtime. A panic inside an actor is recovered and answered with `ErrCallFailed`; in-flight requests are settled when an actor exits, so callers never hang.
- **Synchronous calls carry a budget**: `Call(target, msg, timeout)` shares the delivery path with `Send`; replies arriving after the timeout are treated as dead letters. `Request(specs...)` fans out several calls and collects them in completion order.
- **Zero clock in the kernel**: actors schedule by `Send`ing to themselves; the companion [`timer`](timer/) package provides the structures (multi-level tick queue, hierarchical wheel).
- **Satellite packages on demand**: socket, gate, cluster and debug depend only on the kernel; the kernel knows none of them.

## Quick start

Requires Go 1.27+.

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

Full examples:

```sh
go run ./examples/ping   # Send / Call / timer / graceful exit
go run ./examples/node   # cluster + gate wiring; in another terminal: printf '\x00\x07node2hi' | nc 127.0.0.1 8001
```

## Packages

| Package | Role |
|---|---|
| [`meshion`](meshion/) | Kernel: actors, mailboxes, addressing and aliases, Call/Request, startup and shutdown |
| [`socket`](socket/) | Singleton socket server: events return to the creator's `OnSocket`, pluggable Framer, batched writes |
| [`gate`](gate/) | Gateway actor: forwards frames of new connections to a Watchdog; `Bind` hands a connection over to a business actor |
| [`cluster`](cluster/) | Cross-node `RSend` / `RCall`; Gob, skynet-native wire format, or a custom protocol |
| [`debug`](debug/) | Debug console: `nc` in and run `list` / `stat` / `top` / `kill` / `dump`; plus pprof endpoints |
| [`timer`](timer/) | Timing structures: Queue, Wheel. Pure data structures, no clock |
| [`config`](config/) | Read yaml into a map |

## Performance

AMD Ryzen 5 5600X (4-core VM), Go 1.27, `go test -bench`; single runs, order-of-magnitude only:

| Scenario | Time | Allocs |
|---|---|---|
| `Send` (by handle) | 105 ns/op | 66 B, 1 allocs |
| `Send` (by alias) | 114 ns/op | 54 B, 1 allocs |
| Send → handle → signal back (single actor) | 586 ns/op | 32 B, 1 allocs |
| `Call` round trip | 736 ns/op | 176 B, 3 allocs |
| `Call` with timeout | 1.3 µs/op | 424 B, 6 allocs |
| `Call`, 4 callers on one actor | 753 ns/op | 176 B, 3 allocs |
| `New` + `Kill` one actor | 3.3 µs/op | 984 B, 17 allocs |
| gate echo (TCP round trip, 4 parallel) | 9.6 µs/op | 272 B, 13 allocs |
| timer.Queue arm + remove one timer | 15 ns/op | 0 allocs |
| timer.Queue idle frame | 6 ns/op | 0 allocs |

`Send` measures enqueue time only; the mailbox is unbounded, so when producers outrun the consumer the backlog is flagged by watermark logs. Reproduce with `make bench`.

## Docs

Design notes live in [wiki/](wiki/) (Chinese):

- [layout](wiki/layout.md): directories and dependency direction
- [kernel](wiki/kernel.md): lifecycle, Message, mailbox, Call
- [socket](wiki/socket.md), [gate](wiki/gate.md), [cluster](wiki/cluster.md), [debug](wiki/debug.md), [timer](wiki/timer.md)
- [panic](wiki/panic.md): the framework's panic discipline

For cross-node details see [cluster/README.md](cluster/README.md) and [cluster/skynetcluster/README.md](cluster/skynetcluster/README.md).

## Development

```sh
make ci      # vet + errcheck + staticcheck + go test -race
make bench   # kernel hot path, gate, timer benchmarks
make build   # build examples into bin/
```

Requires Go 1.27. Contribution conventions: [AGENTS.md](AGENTS.md).

## License

[MIT](LICENSE)

## Acknowledgements

[skynet](https://github.com/cloudwu/skynet), [proto.actor](https://github.com/asynkron/protoactor-go), [cherry](https://github.com/ztellab/cherry), [leaf](https://github.com/name5566/leaf), [goscon](https://github.com/ejoy/goscon).
