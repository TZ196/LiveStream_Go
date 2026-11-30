package database

import (
	"time"

	"github.com/redis/go-redis/v9"
)

// redisOptions 显式保留当前驱动的业务默认值，让所有重试和网络等待服从调用方的截止时间。
// 这些参数是保护边界，不代表已经压测出的容量；重试始终沿用同一个 Context。
func redisOptions(addr string) *redis.Options {
	return &redis.Options{
		Addr: addr, ContextTimeoutEnabled: true,
		DialTimeout: 5 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second,
		PoolTimeout: 4 * time.Second, MaxRetries: 3,
		MinRetryBackoff: 8 * time.Millisecond, MaxRetryBackoff: 512 * time.Millisecond,
	}
}

// NewRedisClient 创建点赞、弹幕及维护命令共用策略的客户端，不在构造期间连接服务。
func NewRedisClient(addr string) *redis.Client {
	return redis.NewClient(redisOptions(addr))
}

// NewOwnershipRedisClient 保留归属登记原有的短等待和显式结果核对策略。
// MaxRetries=-1 是 go-redis 关闭命令自动重试的写法，结果未知由 connection_id 核对。
func NewOwnershipRedisClient(addr string) *redis.Client {
	options := redisOptions(addr)
	options.DialTimeout = 600 * time.Millisecond
	options.ReadTimeout = 600 * time.Millisecond
	options.WriteTimeout = 600 * time.Millisecond
	options.PoolTimeout = 1600 * time.Millisecond
	options.MaxRetries = -1
	return redis.NewClient(options)
}
