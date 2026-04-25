package ratelimit

import (
	"fmt"
	"sync"
	"time"
)

type SlidingLimiter struct {
	windowSize      time.Duration // 窗口​小周期的大小 每0.5S 一个小窗口
	maxRequests     int           // 最大请求数​2  每0.5S最多允许2个请求。
	requestTimeList []time.Time   //
	Mutex           sync.Mutex    // 请求锁
}

func NewSlidingLimiter(windowSize time.Duration, maxRequests int) *SlidingLimiter {
	return &SlidingLimiter{
		windowSize:      windowSize,
		maxRequests:     maxRequests,
		requestTimeList: make([]time.Time, 0),
	}
}

func (limiter *SlidingLimiter) AllowRequest() bool {
	limiter.Mutex.Lock()
	defer limiter.Mutex.Unlock()

	currentTime := time.Now()
	for len(limiter.requestTimeList) > 0 && currentTime.Sub(limiter.requestTimeList[0]) > limiter.windowSize {
		//移除最左边的小窗口
		limiter.requestTimeList = limiter.requestTimeList[1:]
	}

	if len(limiter.requestTimeList) >= limiter.maxRequests {
		return false
	}

	limiter.requestTimeList = append(limiter.requestTimeList, currentTime)
	return true
}

func TestSlidingLimiter() {
	limiter := NewSlidingLimiter(500*time.Millisecond, 2) // 每个小周期最多允许2个请求，每秒允许4个请求​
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
