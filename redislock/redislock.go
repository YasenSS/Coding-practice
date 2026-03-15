package redislock

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

const unlockScript = `
if redis.call("GET",KEYS[1]) == ARGV[1] then
	return redis.call("DEL",KEYS[1])
end
return 0`

//redis.call 是 Redis 提供给 Lua 脚本的一个内置函数。
// 它的作用就是在 Lua 脚本里面调用执行 Redis 的原生命令。
//在执行 Lua 脚本时，客户端需要把参数传给 Redis。
// Redis 会把这些参数分成两类：键名 (Keys) 和 普通参数 (Arguments)
//KEYS[1]： 代表客户端传进来的第 1 个键名
//ARGV[1]： 代表客户端传进来的第 1 个普通参数（值）

// 续期脚本
const renewScript = `if redis.call("GET",KEYS[1]) == ARGV[1] then
	return redis.call("PEXPIRE",KEYS[1], ARGV[2])
end
return 0`

//"PEXPIRE"：这是 Redis 的一个原生命令名称。
// 它的作用是设置某个键的过期时间（TTL），单位是毫秒 (Milliseconds)。如果是 EXPIRE 命令，单位则是秒。
// 因为分布式锁的控制通常很精细，所以这里用了毫秒级别的 PEXPIRE
// ARGV[1] 是锁的唯一标识
// ARGV[2] 就是锁的续期时间

type Lock struct {
	client     *redis.Client
	key, value string
	ttl        time.Duration
}

// 获取锁
func NewLock(client *redis.Client, key string, ttl time.Duration) *Lock {
	b := make([]byte, 16)
	rand.Read(b)
	return &Lock{
		client: client,
		key:    key,
		value:  hex.EncodeToString(b),
		ttl:    ttl,
	}
}

// 尝试加锁失败返回
func (l *Lock) TryLock(ctx context.Context) error {
	ok, err := l.client.SetNX(ctx, l.key, l.value, l.ttl).Result()
	// SET key value NX PX milliseconds
	// PX (Milliseconds)： 设置键在指定的毫秒数后过期
	//EX (Seconds)： 设置键在指定的秒数后过期
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("failed to acquire lock")
	}
	return nil
}

// 加锁自旋重试直到成功
func (l *Lock) Lock(ctx context.Context, retry time.Duration) error {
	for {
		if err := l.TryLock(ctx); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retry):
		}
	}
}

// 解锁
func (l *Lock) Unlock(ctx context.Context) error {
	res, err := l.client.Eval(ctx, unlockScript, []string{l.key}, l.value).Int64()
	// .Eval() 是go-redis提供的一个专门用来执行 Lua 脚本的方法。
	// Eval() 方法执行完后，默认返回的是一个未指定类型的通用结果
	// 调用 .Int64() 把 Redis 返回的数据直接强转为 Go 语言的 int64 类型。
	if err != nil {
		return err
	}
	if res == 0 {
		return errors.New("failed to release lock")
	}
	return nil
}

// 锁续期
func (l *Lock) Renew(ctx context.Context) error {
	res, err := l.client.Eval(ctx, renewScript, []string{l.key}, l.value, l.ttl.Milliseconds()).Int64()
	if err != nil {
		return err
	}
	if res == 0 {
		return errors.New("failed to renew lock")
	}
	return nil
}
