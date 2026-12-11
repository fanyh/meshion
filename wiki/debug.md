# debug

调试台 actor,只读观测加显式 kill。

- `console.go` - telnet 命令台:`list`、`stat`、`kill`、`dump`(栈写日志)、`top`(QPS/平均耗时,采样中拒绝重入);响应以单独一行 `.` 收尾。
- `pprof.go` - pprof 采样端点。
