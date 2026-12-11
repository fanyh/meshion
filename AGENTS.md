# AGENTS.md

meshion:Go actor 框架内核(机制原型云风 skynet,但不是 skynet)。第一准则 **keep it simple**——不堆 API、不为扩展预留抽象、不过度分层。

## 索引

- 布局、依赖方向:`wiki/layout.md`
- 卫星包:`wiki/socket.md`、`wiki/cluster.md`、`wiki/gate.md`、`wiki/debug.md`
- 定时结构库:`wiki/timer.md`
- 内核机制(命名、New/ActorBase、Message、mq/session、Call):`wiki/kernel.md`
- panic 纪律:`wiki/panic.md`
- 跨节点机制:`cluster/README.md`、`cluster/skynetcluster/README.md`

## 编码环境

- Go,`gofmt`;go 不在默认 PATH 时 `export PATH=$PATH:/usr/local/go/bin:$HOME/go/bin`。
- 构建/检查入口见 `Makefile`(`make ci` = vet + errcheck + staticcheck + race 测试)。

## 写代码

- 动手前先看同包现有实现,有现成的就复用或改它,不在调用处另写一份。
- 内核单包 `meshion/`,卫星包只依赖内核,内核不认识任何卫星(唯一插槽 `EnableRemote`)。
- 不引入新依赖;不为"更好的范式"中途重构。
- 文件内排布:声明区(const → var → init → type)→ 函数区,先导出后私有,各自按生命周期(创建 → 使用 → 释放)排,不按字母序。
- 注释默认不写,规则见全局;系统说明放包内 README 或 `wiki/`,不放注释。

## 红线

- 内核零时钟、零 timer API;定时由业务自己 `Send` 给自己,调度结构用 `timer/` 库。
- 框架从不 panic,运行期失败一律 `(值, error)`;配置误配可当场 panic(详见 `wiki/panic.md`)。
- mq 无界:Send/Call 投递永不阻塞、永不丢。
- 业务只见 `Msg` 与 `Src`,路由靠 Msg 的 Go 类型,不引入 Type 裸串。

## 测试

- 正确性靠 `test/`(外部黑盒)+ `examples/`;包内 `_test.go` 只补白盒视角(私有门与机制)。
- 改动合入前:`gofmt -l .` 无输出,`go build ./...`、`go vet ./...`、`go test -race ./...` 通过。

## 提交

- 提交前先向用户确认,先给出 diff 摘要和 message。
- 格式:`<subsystem>: <祈使句≤72字符>`,body 讲 why。
- AI 提交带二重标识:`--author` 名字加 ` ai` 后缀 + `Assisted-by` 尾标签(不用 Co-Authored-By):

```bash
git commit -m "socket: 修xx" \
  --trailer="Assisted-by: Claude <noreply@anthropic.com>" \
  --author="$(git config user.name) ai <$(git config user.email)>"
```
