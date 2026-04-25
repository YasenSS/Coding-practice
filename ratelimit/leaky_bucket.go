package ratelimit

import (
	"fmt"
	"sync"
	"time"
)

type LeakyBucketLimiter struct {
	Rate      int
	Capacity  int
	CurReqNum int
	LastTime  time.Time
	Lock      sync.Mutex
}

// NewLeakyBucketLimiter(4, 5) -- 创建一个漏桶，速率为每秒处理4个请求，容量为5个请求​
func NewLeakyBucketLimiter(rate, capacity int) *LeakyBucketLimiter {
	return &LeakyBucketLimiter{
		Rate:     rate,
		Capacity: capacity,
		LastTime: time.Now(),
	}
}

func (l *LeakyBucketLimiter) Allow() bool {
	l.Lock.Lock()
	defer l.Lock.Unlock()

	leakyReqCount := int(time.Since(l.LastTime).Seconds() * float64(l.Rate))

	if leakyReqCount > 0 {
		l.CurReqNum -= leakyReqCount
		l.LastTime = time.Now()
	}

	if l.CurReqNum < 0 {
		l.CurReqNum = 0
	}

	if l.CurReqNum < l.Capacity {
		l.CurReqNum++
		return true
	}
	return false
}

// // MockRequest(10, 50, limiter) 发送10个请求，每50ms发送一个​
func MockLeaky(n int, d time.Duration, l *LeakyBucketLimiter) {
	for i := 0; i < n; i++ {
		time.Sleep(d * time.Millisecond)
		if l.Allow() {
			fmt.Printf("第%d个请求通过\n", i+1)
		} else {
			fmt.Printf("第%d个请求被限流\n", i+1)
		}
	}
}

func TestLeakyBucketLimiter() {
	fmt.Println("=================漏桶算法=================")
	limiter := NewLeakyBucketLimiter(4, 5)
	MockLeaky(10, 50, limiter)
	fmt.Println("------------------------------------------")
}
