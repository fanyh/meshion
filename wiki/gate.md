# gate

网关 actor:包一个监听 socket,帧转投 Watchdog,鉴权后 `Call(gate, Bind)` 移交连接所有权。`gate/gate.go`。

- 消息:`Packet{Conn,Data}`、`Closed{Conn}`(转投断连时的绑定目标)、`Bind{Conn,Target}`(Call 型)、`Kick{Conn}`。
- `Config{Listen, MaxConns, Timeout}`;`MaxConns` 默认 1024,与 socket 全局上限独立。
- `Bind` 返回时此后帧已走新 owner;查无连接 Ret `ErrNoService`。
