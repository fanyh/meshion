# panic 纪律:框架从不 panic

1. **只有希望让 goroutine 停掉时才 panic,且必须与 recover 配对**——落点
   在同一条 goroutine 的入口。
2. 不配 recover 的 panic ⇔ 希望进程终止(上层若有 recover 我们不管)。
   **配置异常走这条**:`Start` 的值类型错、`setwatchmark` 的值域越界——
   启动期误配,当场死优于静默走默认。
3. 运行期失败一律 `(值, error)` + `log.Printf`,连 `running` 门禁也是
   `ErrClosed` 而非 panic。

框架起的 goroutine(loop/serve/Fork/onExit)**必 defer recover**——接住的
只有业务自己的 panic:不崩进程,就地 log。`OnInit` 同款(业务 `OnInit` 里可能
调到会 panic 的 API),recover 收在 init() 小方法里、就地赋 named return
`err = ErrNewPanic`——不赋 = 返回 nil,哨兵判不出来的静默错误。
哨兵**不区分 panic 出自哪一段**:框架只说「没建起来」,定位看 log、处置
归业务;也因此不用 `fmt.Errorf` 包 panic 内容——错误值要确定性
(`errors.Is` 可判),内容进 log 不双重记账。业务自有 goroutine 里的 panic
归业务自己。
