.PHONY: build test test-race vet ci clean run-ping fmt bench errcheck staticcheck

# 编译所有 examples/* 产物到 bin/
build:
	@mkdir -p bin
	go build -o bin/ ./examples/...

test:
	go test ./...

# 并发内核必须跑 race detector：单线程不变量靠它验证
test-race:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -s -w .

# 基准:内核热路径、网关与 timer 库
bench:
	go test -bench=. -benchmem -run=^$ ./meshion/ ./gate/ ./timer/

# CI 入口：静态检查 + 带 race 的全量测试
ci: vet errcheck staticcheck test-race

# 漏判 Call 回报错兜底(wiki/kernel.md「Call 双通道」):测试里的清理 Close() 惯例不查
errcheck:
	errcheck -ignoretests ./...

staticcheck:
	staticcheck ./...

clean:
	go clean ./...
	rm -rf bin/

run-ping:
	go run ./examples/ping
