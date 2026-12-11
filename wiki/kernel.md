# 内核机制

内核是单包 `meshion/`,状态是包级全局。业务只见 `Handle`、`Message`、`Actor`/`ActorBase`。

## 生命周期

- `Start(cfg, boot)`:读内核旋钮(`mq_watchmark`,int,下限 64,类型或下限错 panic),开门,启动 monitor,`New(boot)`。`boot` 可为 nil。cfg 只读不持有。
- `New(actor) (Handle, error)`:必须在 `Start` 之后、`Run` 收尾之前,否则 `ErrClosed`。err≠nil ⇔ handle=0。
  - 分配 handle、入表、注入身份、跑 `OnInit`,成功才起 loop goroutine。
  - `OnInit` 返错或 panic(`ErrNewPanic`)时,`OnRelease` 同步跑一次,须能处理半初始化状态。
  - 同一实例不能 New 两次。
- `Kill(target)`:置 mq 退出标志。loop 退出,残留消息不再消费,跑 `OnRelease`,清算在途 Call,出表,关 `Done`。幂等。
- `Close()`:触发退出,不阻塞。
- `Run()`:阻塞到 SIGTERM 或 `Close`,然后关门、对全部 proc 发 Kill,轮询等 handles 表为空。卡住时每秒 log 剩余 handle。
- `Fork(f)`:带 recover 的裸 goroutine。
- `Done(h)`:`OnRelease` 与在途 Call 清算后关闭;未知 handle 返回已关闭通道。

## Actor 与 ActorBase

`Actor` 接口:`OnInit`、`OnMessage`、`OnSocket`、`OnSignal`、`OnRelease`,外加包私有的 `bind(Handle)`。

业务 struct 值嵌 `ActorBase`,这是满足接口的唯一途径,身份因此不可伪造。

- `OnInit() error`:必写,只做可失败的启动。`Self()` 已可用。
- `OnMessage` / `OnSocket` / `OnSignal` / `OnRelease`:ActorBase 提供默认实现,想订阅哪个覆写哪个。三个消息入口的默认实现只 log,不吞。
- `OnSignal` 不经 mq,与 `OnMessage` 并发,只做原子操作或投递。
- 分发:Msg 类型实现 `SocketEvent` 的进 `OnSocket`,其余进 `OnMessage`;路由在业务 `OnMessage` 里按 Msg 的 Go 类型 switch。串行执行,一个 actor 同一时刻只在一个入口里。
- panic:入口里 panic 被 recover 并 log,若是 Call 则回 `ErrCallFailed`。

基座方法(实名,Src=自己):`Self`、`Send`、`Call`、`RSend`、`RCall`、`Request`。零值未经 New 使用会 log 并按匿名投递。

包级 `Send` / `Call` / `Request` 是匿名版(Src=0),给无身份 goroutine 用。

## 寻址与别名

- 目标 `any` 取 `Handle` 或 `string`(别名),其他类型 log 后按不存在处理。
- `Alias(h, name)`:一个 actor 只能有一个别名,一个名字只能属于一个 actor,名字随 actor 退出释放。错误:`ErrAliasEmpty`、`ErrAliasOnce`、`ErrAliasRepeated`、`ErrNoService`。
- `Query(name)`:名字到 handle,会二次验表。
- handle 是 uint32,回绕时跳过 0 和仍占用的号。

## Message

`Message{Src, dst, session, Msg}`:

- `Src`:寄件人,0=匿名。
- `dst`、`session` 包私有。
- `msg.Ret(val, err)` 回这封信。Send 型消息调 Ret 是 no-op。收件人已不在则 log。

`Signal` 是 `int` 类型载荷,`SendSignal(target, sig)` 同步直调 `OnSignal`,不进 mq。

## mq

- 无界,`push` 永不阻塞、永不丢。只有目标已进入退出态时返 `ErrNoService`。
- 每个 proc 一个 mq,一个 loop goroutine 消费。
- 堆积水位:积压达 `mq_watchmark`(缺省 1024)的 2 倍时 log,之后每再翻倍报一次,清空后复位。

## Call 与 session

`Call(target, msg, timeout) (any, error)`,`timeout<=0` 不限时。任何 goroutine 都能调。

- 目标 proc 持有入站账 `sessions`:Call 先 alloc session 再投递,投递失败则 release。
- 回包:`msg.Ret` 按 session 取账并投给等待方。迟到或重复回包 log 后丢弃。
- 超时:等待方立墓碑(账里留 nil 占号),返 `ErrTimeout`;迟到回包命中墓碑被销毁。session 号回绕时跳过占用号,墓碑使号不会误投新请求。
- 目标退出:`OnRelease` 之后清算全部在途账,代答 `ErrNoService`,等待立即解除。
- 在 actor 内 Call 自己会死锁。给自己的消息用 `Send`。

err 有两类,`errors.Is` 区分:

- 业务错误:actor 通过 `msg.Ret(nil, err)` 回的。
- 框架错误:`ErrNoService`(不存在、已 Kill、拒收)、`ErrTimeout`、`ErrCallFailed`(`OnMessage` panic)。

## Request

`Request(items...)` 并发发起一组 Call,`Select(timeout)` 返回 `iter.Seq2[int, Result]`,按完成顺序产出 `(下标, Result)`。

- 未提前 break 时每成员恰好一条 Result。超时则未完成者产出 `ErrTimeout`,`Err()` 返回 `ErrTimeout`。
- 一个 group 只能 Select 一次。提前 break 收摊时,在途成员立墓碑。

## 远程插槽

内核唯一对集群的认知是 `EnableRemote(RemoteHook{Send, Call})`,由 cluster 在启动时装入。`RSend` / `RCall` 判空后直调 hook,未启用返 `ErrNoService` 并 log。

## 观测

- `Stats()`:每 actor 的 MQ 长度、累计投递数、已处理数、累计分发耗时、在途入站 Call 数。各字段不同时刻采样,不可作控制流依据。
- monitor:每 5s 扫描,某 actor 在同一条消息上超过 5s 则 log `[endless]`,同一条消息只报一次。
- goroutine 带 pprof 标签 `handle=N`。
- 日志:`meshion.Logger`(`*log.Logger`),各包各有自己的 `Logger`,用 `SetOutput/SetFlags` 配,不碰全局 `log`。

## 定时

内核零时钟、零 timer API。延迟唤醒由业务用 runtime timer 给自己 `Send`,在 `OnMessage` 里处理。调度结构见 `timer/` 库。
