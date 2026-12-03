package config

import (
	"encoding/base64"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config 保存当前阶段需要的运行设置。
type Config struct {
	HTTPAddr            string        // HTTP 服务监听地址
	LogLevel            slog.Level    // 日志最低输出级别
	ShutdownTimeout     time.Duration // 服务关闭时的最长等待时间
	WSJoinTimeout       time.Duration // 握手准入至首屏写出的总预算
	MySQLAddr           string        // MySQL 的 TCP 地址
	MySQLDatabase       string        // 应用数据库名称
	MySQLUser           string        // 应用数据库账号
	MySQLPassword       string        // 仅从环境变量读取，不写入日志
	JWTSecret           []byte        // Base64 环境变量解码后的签名密钥，不写入日志
	PasswordConcurrency int           // 单 API 同时执行密码派生的上限
}

// Default 返回未指定配置时使用的默认值。
func Default() Config {
	return Config{
		HTTPAddr:            "127.0.0.1:8080",
		LogLevel:            slog.LevelInfo,
		ShutdownTimeout:     30 * time.Second,
		WSJoinTimeout:       6 * time.Second,
		MySQLAddr:           "127.0.0.1:3306",
		MySQLDatabase:       "livestream",
		MySQLUser:           "livestream",
		PasswordConcurrency: 4,
	}
}

// Usage 是 -h 显示的帮助文字，实际默认值由 Default 提供。
const Usage = `用法：api [参数]
  -addr host:port          HTTP 监听地址，默认 127.0.0.1:8080
  -log-level level         日志级别：debug、info、warn、error，默认 info
  -shutdown-timeout value  关闭等待时间，需要为正数并带单位，默认 30s

环境变量：LIVESTREAM_HTTP_ADDR、LIVESTREAM_LOG_LEVEL、
LIVESTREAM_SHUTDOWN_TIMEOUT。
优先级：命令行参数 > 环境变量 > 默认值。
程序不会自动读取 .env 文件。

MySQL 配置仅使用环境变量：
  LIVESTREAM_MYSQL_ADDR      默认 127.0.0.1:3306
  LIVESTREAM_MYSQL_DATABASE  默认 livestream
  LIVESTREAM_MYSQL_USER      默认 livestream
  LIVESTREAM_MYSQL_PASSWORD  必填，无默认密码

JWT 配置仅使用环境变量：
  LIVESTREAM_JWT_SECRET      必填，至少 32 随机字节的标准 Base64 编码

WebSocket 接入配置仅使用环境变量：
  LIVESTREAM_WS_JOIN_TIMEOUT  默认 6s，须大于零且不超过 7s；不限制长连接存活

密码计算配置仅使用环境变量：
  LIVESTREAM_PASSWORD_CONCURRENCY  正整数，默认 4，按机器资源与压测调整
`

// Load 按顺序合并配置，再检查最终值；此函数不启动 HTTP 服务。
func Load(args []string) (Config, error) {
	// 1. 先准备默认值。级别和时长暂存为字符串，合并完成后再转换。
	defaults := Default()
	httpAddr := defaults.HTTPAddr
	logLevelText := defaults.LogLevel.String()
	shutdownTimeoutText := defaults.ShutdownTimeout.String()

	// 2. 用已设置的环境变量覆盖默认值，显式空值也留给后续校验。
	envAddr, exists := os.LookupEnv("LIVESTREAM_HTTP_ADDR")
	if exists {
		httpAddr = envAddr
	}

	envLevel, exists := os.LookupEnv("LIVESTREAM_LOG_LEVEL")
	if exists {
		logLevelText = envLevel
	}

	envTimeout, exists := os.LookupEnv("LIVESTREAM_SHUTDOWN_TIMEOUT")
	if exists {
		shutdownTimeoutText = envTimeout
	}

	// 3. 将命令行参数绑定到变量，Parse 会用用户传入的值覆盖它们。
	flags := flag.NewFlagSet("api", flag.ContinueOnError)
	// 由入口统一显示帮助和错误，避免解析器回显原始参数。
	flags.SetOutput(io.Discard)
	flags.StringVar(&httpAddr, "addr", httpAddr, "HTTP 监听地址")
	flags.StringVar(&logLevelText, "log-level", logLevelText, "日志级别")
	flags.StringVar(&shutdownTimeoutText, "shutdown-timeout", shutdownTimeoutText, "关闭等待时间")

	err := flags.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		return Config{}, flag.ErrHelp
	}
	if err != nil {
		return Config{}, errors.New("命令行参数无效，请使用 -h 查看支持的参数")
	}
	if flags.NArg() != 0 {
		return Config{}, errors.New("不支持未命名的参数，请使用 -h 查看帮助")
	}

	// 4. 只校验最终值，因此正确的命令行参数可以覆盖无效的环境变量。
	host, port, err := net.SplitHostPort(httpAddr)
	if err != nil {
		return Config{}, errors.New("LIVESTREAM_HTTP_ADDR / -addr 必须采用 host:port 格式")
	}
	if strings.ContainsAny(host, "/\\?#@ \t\r\n") {
		return Config{}, errors.New("LIVESTREAM_HTTP_ADDR / -addr 的主机部分包含非法字符")
	}
	portNumber, err := strconv.ParseUint(port, 10, 16)
	if err != nil || portNumber == 0 {
		return Config{}, errors.New("LIVESTREAM_HTTP_ADDR / -addr 的端口必须是 1 到 65535 的数字")
	}

	var logLevel slog.Level
	switch strings.ToLower(logLevelText) {
	case "debug":
		logLevel = slog.LevelDebug
	case "info":
		logLevel = slog.LevelInfo
	case "warn":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		return Config{}, errors.New("LIVESTREAM_LOG_LEVEL / -log-level 必须是 debug、info、warn 或 error")
	}

	shutdownTimeout, err := time.ParseDuration(shutdownTimeoutText)
	if err != nil || shutdownTimeout <= 0 {
		return Config{}, errors.New("LIVESTREAM_SHUTDOWN_TIMEOUT / -shutdown-timeout 必须是带单位的正数，例如 30s")
	}

	// 5. API 和迁移命令共用数据库配置；迁移命令无需读取 HTTP 参数。
	cfg, err := LoadMySQL()
	if err != nil {
		return Config{}, err
	}
	cfg.HTTPAddr = httpAddr
	cfg.LogLevel = logLevel
	cfg.ShutdownTimeout = shutdownTimeout
	if value, configured := os.LookupEnv("LIVESTREAM_WS_JOIN_TIMEOUT"); configured {
		join, err := time.ParseDuration(value)
		if err != nil || join <= 0 || join > 7*time.Second {
			return Config{}, errors.New("LIVESTREAM_WS_JOIN_TIMEOUT 须大于零且不超过 7s，为前端 8s 首屏等待保留余量")
		}
		cfg.WSJoinTimeout = join
	}
	if value, configured := os.LookupEnv("LIVESTREAM_PASSWORD_CONCURRENCY"); configured {
		concurrency, err := strconv.Atoi(value)
		if err != nil || concurrency < 1 {
			return Config{}, errors.New("LIVESTREAM_PASSWORD_CONCURRENCY 必须是正整数")
		}
		cfg.PasswordConcurrency = concurrency
	}
	secretText := os.Getenv("LIVESTREAM_JWT_SECRET")
	secret, err := base64.StdEncoding.Strict().DecodeString(secretText)
	if err != nil || len(secret) < 32 {
		return Config{}, errors.New("LIVESTREAM_JWT_SECRET 必须是至少 32 随机字节的标准 Base64 编码")
	}
	cfg.JWTSecret = secret
	return cfg, nil
}

// LoadShutdownTimeout 让 Worker 读取同一退出预算，不依赖 API 的 JWT、端口或密码计算设置。
func LoadShutdownTimeout() (time.Duration, error) {
	value, configured := os.LookupEnv("LIVESTREAM_SHUTDOWN_TIMEOUT")
	if !configured {
		return Default().ShutdownTimeout, nil
	}
	budget, err := time.ParseDuration(value)
	if err != nil || budget <= 0 {
		return 0, errors.New("LIVESTREAM_SHUTDOWN_TIMEOUT 必须是带单位的正数")
	}
	return budget, nil
}

// WorkerBatch 只约束持久化成员的内存批次；两个业务独立使用同一组参数。
type WorkerBatch struct {
	Size     int           // 每批最多收集的消息条数。
	Wait     time.Duration // 从第一条消息开始计算的凑批等待时间。
	MaxBytes int           // 每批 Key、Value 和 Headers 的字节上限，不等于进程内存。
}

// Validate 限制批次规模与等待时间，避免错误配置造成无限缓冲或长期占用分区。
func (batch WorkerBatch) Validate() error {
	if batch.Size < 1 || batch.Size > 1000 {
		return errors.New("LIVESTREAM_WORKER_BATCH_SIZE 须为 1 到 1000 之间的整数")
	}
	if batch.Wait <= 0 || batch.Wait > time.Second {
		return errors.New("LIVESTREAM_WORKER_BATCH_WAIT 须大于零且不超过 1s")
	}
	if batch.MaxBytes < 64*1024 || batch.MaxBytes > 16*1024*1024 {
		return errors.New("LIVESTREAM_WORKER_BATCH_MAX_BYTES 须为 65536 到 16777216 之间的整数")
	}
	return nil
}

// LoadWorkerBatch 读取 Worker 专用配置；API 实时消费不读取或使用这些参数。
func LoadWorkerBatch() (WorkerBatch, error) {
	batch := WorkerBatch{Size: 500, Wait: 50 * time.Millisecond, MaxBytes: 1024 * 1024}
	if value, exists := os.LookupEnv("LIVESTREAM_WORKER_BATCH_SIZE"); exists {
		size, err := strconv.Atoi(value)
		if err != nil {
			return WorkerBatch{}, errors.New("LIVESTREAM_WORKER_BATCH_SIZE 必须是整数")
		}
		batch.Size = size
	}
	if value, exists := os.LookupEnv("LIVESTREAM_WORKER_BATCH_WAIT"); exists {
		wait, err := time.ParseDuration(value)
		if err != nil {
			return WorkerBatch{}, errors.New("LIVESTREAM_WORKER_BATCH_WAIT 必须是带单位的时长")
		}
		batch.Wait = wait
	}
	if value, exists := os.LookupEnv("LIVESTREAM_WORKER_BATCH_MAX_BYTES"); exists {
		maximum, err := strconv.Atoi(value)
		if err != nil {
			return WorkerBatch{}, errors.New("LIVESTREAM_WORKER_BATCH_MAX_BYTES 必须是整数字节数")
		}
		batch.MaxBytes = maximum
	}
	if err := batch.Validate(); err != nil {
		return WorkerBatch{}, err
	}
	return batch, nil
}

// LoadMySQL 只读取和校验数据库配置，供 API 与独立迁移命令复用。
func LoadMySQL() (Config, error) {
	cfg := Default()
	value, exists := os.LookupEnv("LIVESTREAM_MYSQL_ADDR")
	if exists {
		cfg.MySQLAddr = value
	}
	value, exists = os.LookupEnv("LIVESTREAM_MYSQL_DATABASE")
	if exists {
		cfg.MySQLDatabase = value
	}
	value, exists = os.LookupEnv("LIVESTREAM_MYSQL_USER")
	if exists {
		cfg.MySQLUser = value
	}
	// 密码不放在命令行参数中，避免进入命令历史和进程参数。
	cfg.MySQLPassword = os.Getenv("LIVESTREAM_MYSQL_PASSWORD")

	mysqlHost, mysqlPort, err := net.SplitHostPort(cfg.MySQLAddr)
	if err != nil || mysqlHost == "" || strings.ContainsAny(mysqlHost, "/\\?#@ \t\r\n") {
		return Config{}, errors.New("LIVESTREAM_MYSQL_ADDR 必须包含有效主机和端口，例如 127.0.0.1:3306")
	}
	mysqlPortNumber, err := strconv.ParseUint(mysqlPort, 10, 16)
	if err != nil || mysqlPortNumber == 0 {
		return Config{}, errors.New("LIVESTREAM_MYSQL_ADDR 的端口必须是 1 到 65535 的数字")
	}
	if strings.TrimSpace(cfg.MySQLDatabase) == "" || strings.TrimSpace(cfg.MySQLUser) == "" {
		return Config{}, errors.New("LIVESTREAM_MYSQL_DATABASE 和 LIVESTREAM_MYSQL_USER 不能为空")
	}
	if cfg.MySQLPassword == "" {
		return Config{}, errors.New("请通过 LIVESTREAM_MYSQL_PASSWORD 设置数据库密码")
	}

	return cfg, nil
}
