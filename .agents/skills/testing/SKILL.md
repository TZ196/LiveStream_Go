---
name: testing
description: 准备或执行本项目的格式、静态检查、构建、本地测试、竞态检测、跨组件故障验证及验收记录时使用。
---

# 先确认测试实际存在，再选择验证范围

1. 从 [验收计划](../../../docs/verification/plan.md)选案例，记录提交、未提交差异、运行目录、版本和隔离目标。检查文件系统中的用例和[忽略规则](../../../.gitignore)。全新检出不带本地测试，禁止提交测试源码、依赖历史脚本一定可用或恢复 P1a 已删除用例。
2. 按影响选下表。命令失败要保留退出状态。输出 `no test files`、`no tests to run`、全部跳过和缺少外部服务均不能算执行了目标用例。

| 范围与目录 | 执行与取证 |
| --- | --- |
| 纯规则或文档，根目录 | `python3 .agents/check.py`、`git diff --check`、`git diff --cached --check`，审阅未跟踪与暂存内容 |
| Go，backend | 对改动文件 `gofmt -l` 应无输出。执行 `go vet ./...`、`go test ./...`、`go build ./cmd/api ./cmd/migrate ./cmd/worker`。改到其他命令则另构建 |
| 并发，backend | 查 `go env GOOS GOARCH CGO_ENABLED` 和编译器，存在相关用例时执行 `go test -race -count=1 ./...` 或缩小到受影响包。无用例时说明缺口，视场景补真实进程并发验证 |
| Vue，frontend | 核对 [scripts](../../../frontend/package.json)，执行 `npm run type-check`、`npm run build`，有 `tests/*.test.cjs` 再运行 `npm test`。另行核对实际浏览器流程 |
| Compose，根目录 | `docker compose -f deployments/docker/compose.yaml config --quiet` 验配置。启动与健康、业务就绪分别取证 |

3. 新用例覆盖正常、拒绝、边界和重复。跨服务测试先按[运行说明](../../../docs/deployment.md)确认隔离库、Redis、Broker 和独立配置。互动开关变化覆盖两项皆关、单开和双开。模拟重试、重放及恢复时，同时核对请求结果、页面、Redis、SQL 和分区位置。禁止对共享环境注入故障。
4. **验收** 每项列出命令、预期、实际结果及限制，标记通过、失败、未运行或不适用。失败修复后重跑涉及路径，历史证据单独标注。仅在确有执行记录时填写观测值。
