package ratelimit

import (
	"fmt"
	"sync"
	"time"
)

type TokenBucketLimiter struct {
	rate        int
	capacity    int
	curTokenNum int
	lastTime    time.Time
	lock        sync.Mutex
}

func NewTokenBucketLimiter(rate, capacity int) *TokenBucketLimiter {
	return &TokenBucketLimiter{
		rate:        rate,
		capacity:    capacity,
		lastTime:    time.Now(),
		curTokenNum: capacity,
	}
}

func (l *TokenBucketLimiter) Allow() bool {
	l.lock.Lock()
	defer l.lock.Unlock()
	//计算两次请求内生成的令牌数
	tokenCount := int(time.Since(l.lastTime).Seconds() * float64(l.rate))

	if tokenCount > 0 {
		l.curTokenNum += tokenCount
		l.lastTime = time.Now()
	}

	if l.curTokenNum > l.capacity {
		l.curTokenNum = l.capacity
	}

	if l.curTokenNum > 0 {
		l.curTokenNum--
		return true
	}
	return false
}

func MockRequest(n int, d time.Duration, l *TokenBucketLimiter) {
	for i := 0; i < n; i++ {
		time.Sleep(d * time.Millisecond)
		if l.Allow() {
			fmt.Printf("第%d个请求通过\n", i+1)
		} else {
			fmt.Printf("第%d个请求被限流\n", i+1)
		}
	}
}

func TestTokenBucketLimiter() {
	fmt.Println("=================令牌桶算法=================")
	// 创建一个令牌桶，令牌的生成速度为每秒4个，桶容量为5个请求​
	limiter := NewTokenBucketLimiter(4, 5)
	// 发送10个请求，每50ms发送一个​
	MockRequest(10, 50, limiter)
	fmt.Println("------------------------------------------")
}
