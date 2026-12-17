---
name: go-development
description: 实现或排查 backend 中的 Go 服务、依赖组装、错误处理、并发和资源释放时使用。
---

# 沿调用栈修改 Go 模块

1. 在 [backend](../../../backend) 核对 go.mod、调用者和现有错误类型。用[房间服务](../../../backend/internal/room/service.go)和[仓储](../../../backend/internal/room/repository.go)区分业务校验、持久化与事务责任。先复用已有方法，按实际依赖拆函数。
2. 新配置在 [config](../../../backend/internal/config) 校验范围与组合，再到 [API](../../../backend/cmd/api/main.go) 或 [Worker](../../../backend/cmd/worker/main.go) 组装。检查关闭开关的路径不会初始化多余依赖，部分启动失败也会释放已打开的资源。
3. 传递调用方 Context，保留可供 `errors.Is/As` 判断的错误。用中文说明竞态与不直观的边界。日志记录动作和必要标识，禁止记录凭据和原始敏感内容。
4. 画清锁保护的字段、队列生产者、消费者和关闭方。阻塞等待必须能结束，避免持有共享锁等待无期限 I/O、重复关闭或向已关闭通道发送。核对取消、超时、退出并发到达时的执行路径。

**验收** 在 backend 对修改文件运行 `gofmt`，执行 `go vet ./...`、`go test ./...` 和 `go build ./cmd/api ./cmd/migrate ./cmd/worker`。其他命令单独构建。按[测试流程](../testing/SKILL.md)核对实际用例、竞态和启动失败场景。
