# timer

定时调度结构库,纯数据结构:不认钟、不起 goroutine、非并发安全;`now` 由调用方传入。内核不依赖它。

## 文件

- `queue.go` - Queue:多级刻度表,存 `(at, key)`,到期交出 key
- `wheel.go` - Wheel:分层时间轮,存回调,到期执行

## 要点

- `Queue`:`NewQueue(now, slots...)` 逐级给格数,量程 = Πslots;`Add`/`Remove` 按 `(at, key)`;`Update(now)` 返回到期 key;超量程 `Add` 返回 false。
- `Wheel`:`NewWheel(tick)`;`Timeout(at, fn)` 登记,`Update(now)` 触发;超量程(2^31 格)返回 false;`Update` 内部重入直接忽略。
- 业务用法:自己的 actor 持有结构,runtime timer 给自己 `Send` 驱动 `Update`(见 `kernel.md`「定时」)。
