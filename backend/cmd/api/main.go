package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	"github.com/TZ196/LiveStream_Go/backend/internal/database"
	"github.com/TZ196/LiveStream_Go/backend/internal/httpserver"
	"github.com/TZ196/LiveStream_Go/backend/internal/logging"
	"github.com/TZ196/LiveStream_Go/backend/internal/realtime"
	"github.com/TZ196/LiveStream_Go/backend/internal/room"
	"github.com/TZ196/LiveStream_Go/backend/internal/user"
	"github.com/redis/go-redis/v9"
)

// main 读取 API 配置并启动服务，启动或运行失败时记录原因并以失败状态退出。
func main() {
	// 配置读取失败时也需要记录日志，此时先使用默认日志级别。
	startupLogger := logging.New(os.Stdout, slog.LevelInfo)
	startupLogger = startupLogger.With("service", "api", "stage", httpserver.Stage)

	// os.Args 的第一个元素是程序名，从第二个元素开始才是启动参数。
	cfg, err := config.Load(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Print(config.Usage)
		return
	}
	if err != nil {
		startupLogger.Error("config_invalid", "error", err)
		os.Exit(1)
	}

	// 配置有效后，按指定级别建立正式日志，再组装和启动服务。
	logger := logging.New(os.Stdout, cfg.LogLevel)
	logger = logger.With("service", "api", "stage", httpserver.Stage)
	logging.ConfigureHertz(cfg.LogLevel)

	err = run(cfg, logger)
	if err != nil {
		logger.Error("api_failed", "error", err)
		os.Exit(1)
	}
}

// run 管理数据库连接与 HTTP 服务的启动、运行和退出，失败时把错误交给 main。
func run(cfg config.Config, logger *slog.Logger) error {
	// 停止信号也要能取消数据库初始化，避免启动期间一直等待连接。
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// 连接和结构检查共用 5 秒预算；迁移命令则只连接，不要求表已经存在。
	startupCtx, cancel := context.WithTimeout(runCtx, 5*time.Second)
	db, err := database.Open(startupCtx, cfg)
	if err != nil {
		cancel()
		if runCtx.Err() != nil {
			logger.Info("startup_cancelled")
			return nil
		}
		return err
	}
	err = database.CheckSchema(startupCtx, db)
	cancel()
	if err != nil {
		closeErr := database.Close(db)
		if runCtx.Err() != nil {
			logger.Info("startup_cancelled")
			return closeErr
		}
		return errors.Join(err, closeErr)
	}
	// 在入口组装业务依赖：Repository 使用 GORM，Service 使用 Repository。
	userRepository := user.NewRepository(db)
	userService, err := user.NewService(userRepository, cfg.PasswordConcurrency)
	if err != nil {
		return errors.Join(err, database.Close(db))
	}
	tokens := user.NewTokens(cfg.JWTSecret)
	roomRepository := room.NewRepository(db)
	roomService := room.NewService(roomRepository)
	apiServer := httpserver.New(cfg, logger, db, userService, roomService, tokens)
	manager := realtime.NewManager(roomService, nil, nil, nil, userRepository, "")
	var wsRedis *redis.Client
	if os.Getenv("LIVESTREAM_ENABLE_LIKES") == "true" || os.Getenv("LIVESTREAM_ENABLE_DANMAKU") == "true" {
		limit, err := config.LoadWSConnectionLimit()
		if err != nil {
			return errors.Join(err, database.Close(db))
		}
		redisAddr := os.Getenv("LIVESTREAM_REDIS_ADDR")
		if redisAddr == "" {
			return errors.Join(errors.New("启用 WebSocket 须设置 LIVESTREAM_REDIS_ADDR"), database.Close(db))
		}
		wsRedis = database.NewOwnershipRedisClient(redisAddr)
		manager.ConfigureOwnership(wsRedis, limit, cfg.WSJoinTimeout)
		apiServer.EnableRealtime(manager, os.Getenv("LIVESTREAM_WS_ORIGIN"))
	}
	stopLikes, err := startLikes(runCtx, db, manager, logger)
	if err != nil {
		manager.Close()
		if wsRedis != nil {
			_ = wsRedis.Close()
		}
		return errors.Join(err, database.Close(db))
	}
	stopDanmaku := startDanmaku(runCtx, db, roomService, userRepository, manager, apiServer, logger)
	capabilities, stopCapabilities := context.WithCancel(runCtx)
	var realtimeJobs sync.WaitGroup
	realtimeJobs.Go(func() { manager.RunCapabilities(capabilities) })
	if wsRedis != nil {
		realtimeJobs.Go(func() { manager.RunPresence(capabilities) })
	}
	realtimeDone := make(chan struct{})
	go func() { realtimeJobs.Wait(); close(realtimeDone) }()

	apiServer.MarkReady()
	logger.Info("api_starting", "addr", cfg.HTTPAddr, "log_level", cfg.LogLevel.String(), "shutdown_timeout", cfg.ShutdownTimeout.String())
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- apiServer.Hertz.Run() }()
	var serveErr error
	serverReturned := false
	select {
	case serveErr = <-serverErrors:
		serverReturned = true
	case <-runCtx.Done():
		logger.Info("shutdown_requested")
	}
	// 从收到信号或运行错误时起只创建一次总预算，不能等 Hertz 先耗完再重新计时。
	shutdown, cancelShutdown := context.WithTimeout(context.WithoutCancel(runCtx), cfg.ShutdownTimeout)
	defer cancelShutdown()
	stop()
	apiServer.MarkStopping()
	manager.StopAdmission()
	stopCapabilities()
	httpDone := make(chan struct{})
	var httpErr error
	if serverReturned {
		close(httpDone)
	} else {
		// 停止监听与 WebSocket 收尾协同推进；共享依赖仍留到全部使用者结束后再关闭。
		go func() { defer close(httpDone); httpErr = apiServer.Hertz.Shutdown(shutdown) }()
	}
	var cleanupErr error
	completed := []string{}
	if err := manager.CloseContext(shutdown); err != nil {
		cleanupErr = errors.Join(cleanupErr, err)
	} else {
		completed = append(completed, "websockets")
	}
	if err := waitShutdown(shutdown, "realtime_background", realtimeDone); err != nil {
		cleanupErr = errors.Join(cleanupErr, err)
	} else {
		completed = append(completed, "realtime_background")
	}
	if err := waitShutdown(shutdown, "http", httpDone); err != nil {
		cleanupErr = errors.Join(cleanupErr, err)
	} else if httpErr != nil {
		cleanupErr = errors.Join(cleanupErr, httpErr)
		cancelShutdown()
	} else {
		completed = append(completed, "http")
	}
	if err := stopLikes(shutdown); err != nil {
		cleanupErr = errors.Join(cleanupErr, err)
	} else {
		completed = append(completed, "likes")
	}
	if err := stopDanmaku(shutdown); err != nil {
		cleanupErr = errors.Join(cleanupErr, err)
	} else {
		completed = append(completed, "danmaku")
	}
	if cleanupErr != nil {
		logger.Error("shutdown_incomplete", "completed", completed, "error", cleanupErr, "shared_dependencies_retained", true)
		// 仍有使用者时保留共享池，由异常进程退出回收，不能误报正常关闭或提前释放。
		return errors.Join(serveErr, cleanupErr)
	}
	if wsRedis != nil {
		cleanupErr = errors.Join(cleanupErr, wsRedis.Close())
	}
	cleanupErr = errors.Join(cleanupErr, database.Close(db))
	if cleanupErr != nil {
		return errors.Join(serveErr, cleanupErr)
	}
	logger.Info("api_stopped", "completed", completed)
	return serveErr
}

// waitShutdown 只观察组件的真实完成信号，不为每一步创建新的完整关闭预算。
func waitShutdown(ctx context.Context, component string, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%s: %w", component, ctx.Err())
	}
}
