package ratelimit

import (
	"fmt"
	"sync"
	"time"
)

// time.Time 结构体。表示的是一个具体的时间点。比如“2026年4月8日 10:30:00”
type FixedLimiter struct {
	windowSize  time.Duration // 窗口大小​，1，时长
	maxRequests int           // 最大请求数​，3  每秒最多3个请求
	requests    int           // 当前窗口内的请求数​
	lastReset   time.Time     // 上次窗口重置时间​
	resetMutex  sync.Mutex    // 重置锁
}

const formatTime = "2006-01-02 15:04:05"

func NewFixedLimiter(windowSize time.Duration, maxRequest int) *FixedLimiter {
	return &FixedLimiter{
		windowSize:  windowSize,
		maxRequests: maxRequest,
		lastReset:   time.Now(),
	}
}

func (limiter *FixedLimiter) AllowRequest() bool {
	limiter.resetMutex.Lock()
	defer limiter.resetMutex.Unlock()

	if time.Since(limiter.lastReset) >= limiter.windowSize {
		limiter.requests = 0
		limiter.lastReset = time.Now()
	}
	if limiter.requests >= limiter.maxRequests {
		return false
	}
	limiter.requests++
	return true
}

func TestFixedLimiter() {
	fmt.Println(time.Now().Unix())
	limiter := NewFixedLimiter(1*time.Second, 3) // 每秒最多允许4个请求​
	for i := 0; i < 20; i++ {
		now := time.Now().Format(formatTime)
		if limiter.AllowRequest() {
			fmt.Println(now + " 请求通过")
		} else {
			fmt.Println(now + " 请求被限流")
		}
		time.Sleep(100 * time.Millisecond)
	}
}


