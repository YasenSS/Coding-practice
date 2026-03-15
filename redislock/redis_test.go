package redislock

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRedisLock() {
	// 1. 初始化 Redis 客户端 (假设你的 Redis 跑在本地默认端口)
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	defer client.Close()

	ctx := context.Background()

	// 2. 创建锁：TTL 设置为 3 秒 (故意设置得很短，用来测试看门狗)
	lockKey := "my_business_order_lock"
	lockTTL := 3 * time.Second
	myLock := NewLock(client, lockKey, lockTTL)

	// 3. 尝试加锁：设置一个 5 秒的超时 Context，防止一直死等
	timeoutCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	fmt.Println("▶️ 正在尝试获取锁...")
	// 阻塞加锁，每 500 毫秒重试一次
	err := myLock.Lock(timeoutCtx, 500*time.Millisecond)
	if err != nil {
		fmt.Printf("❌ 获取锁失败 (可能超时或出错): %v\n", err)
		return
	}
	fmt.Println("✅ 成功获取到锁！")

	// 4. 启动看门狗 (Watchdog) 自动续期
	// 创建一个 done channel，用于在业务执行完后通知看门狗退出
	done := make(chan struct{})
	go startWatchdog(ctx, myLock, lockTTL, done)

	// 5. 模拟耗时很长的业务逻辑 (耗时 8 秒)
	// 注意：锁本身的 TTL 只有 3 秒，如果没有看门狗，锁早就过期被别人抢走了
	fmt.Println("⏳ 开始执行复杂业务逻辑 (预计耗时 8 秒)...")
	time.Sleep(8 * time.Second)
	fmt.Println("🎉 业务逻辑执行完毕！")

	// 6. 业务执行完，必须关闭看门狗，并释放锁
	close(done) // 发送信号，关闭看门狗协程

	err = myLock.Unlock(ctx)
	if err != nil {
		fmt.Printf("❌ 释放锁失败: %v\n", err)
	} else {
		fmt.Println("🔓 成功释放锁！")
	}
}

// startWatchdog 是看门狗的核心运行逻辑
func startWatchdog(ctx context.Context, lock *Lock, ttl time.Duration, done <-chan struct{}) {
	// 续期的时间间隔通常设置为 TTL 的 1/3。
	// 比如 TTL 是 3 秒，我们每隔 1 秒就去续一次期，保证绝对安全。
	ticker := time.NewTicker(ttl / 3)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			// 定时器触发，执行续期 Lua 脚本
			fmt.Println("   🐶 [看门狗] 锁快过期了，正在自动续期...")
			err := lock.Renew(ctx)
			if err != nil {
				// 实际生产环境中，如果续期失败（比如 Redis 网络波动），
				// 可能需要记录严重日志，甚至中断当前的业务逻辑。
				fmt.Printf("   ⚠️ [看门狗] 续期失败: %v\n", err)
				return
			}
			fmt.Println("   🐶 [看门狗] 续期成功，锁的寿命重置！")

		case <-done:
			// 接收到主流程发来的关闭信号
			fmt.Println("   🛑 [看门狗] 收到下班通知，停止续期任务。")
			return
		}
	}
}
