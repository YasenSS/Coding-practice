package main

import (
	"fmt"
	"time"

	"golang.org/x/time/rate"
)

func testRate() {
	fmt.Println("================= 官方 rate 库限流演示 =================")

	// 1. 初始化限流器
	// rate.Limit(4) 表示每秒产生 4 个令牌 (即每 250ms 一个)
	// 5 表示桶的容量 (Burst 容量)
	limiter := rate.NewLimiter(rate.Limit(4), 5)

	// 2. 模拟请求
	// 我们模拟 10 个请求，每 50ms 来一个
	for i := 1; i <= 10; i++ {
		time.Sleep(50 * time.Millisecond)

		// 3. 调用 Allow() 判断是否放行
		// Allow() 是非阻塞的：如果有令牌立即返回 true 并消耗一个，否则返回 false
		if limiter.Allow() {
			fmt.Printf("第 %2d 个请求通过 ✅ (当前时间: %s)\n", i, time.Now().Format("15:04:05.000"))
		} else {
			fmt.Printf("第 %2d 个请求被限流 ❌ (当前时间: %s)\n", i, time.Now().Format("15:04:05.000"))
		}
	}
	fmt.Println("------------------------------------------")
}

func main() {
	// ratelimit.TestTokenBucketLimiter()
	// testRate()
	lastTime := time.Now()
	time.Sleep(5 * time.Second)
	fmt.Println(time.Since(lastTime))
}
