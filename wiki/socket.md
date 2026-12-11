# socket

包级 socket server,依赖内核。

## 文件

- `socket.go` - Listen/Connect/Write/Close、事件类型、全局容量
- `config.go` - Config{Addr, Timeout}
- `framer.go` - Framer 接口
- `i2framer.go` / `i4framer.go` / `lineframer.go` - 2 字节头(≤64KB)、4 字节头、按 `\n`

## 要点

- 事件 `Open/Data/Closed/Error` 实现 `SocketEvent`,以消息进创建者的 `OnSocket`;accept 出的连接归监听口的创建者。
- `Write` 入队即返,任意 goroutine 可调;`Close` 排空后关,总期限 `Timeout`。
- `Closed` 每连接一次,不是最终释放;EOF 后仍可回写,业务须 `Close`。
- owner 退出后底层连接自动关。
- 全局软容量默认 65535,`SetMaxSockets` 调;超额 `ErrSocketLimit`。
- `Timeout` 默认 10s:拨号期限、单次写熔断、Close 排空期限。
- Framer 实现必须无状态;截断帧返回 `ErrUnexpectedEOF`。
