package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

/*
*
你需要实现的目标函数 target

@param ctx 控制当前调用的生命周期；
@param id 是一个随机字符串，例如 6A10A467-2842-A460-5353-DBE7D41986B7；
@param job 是一个耗时操作，可能：
  - 正常返回
  - 返回 error
  - panic

@return count 表示【成功参与本次 job 执行】的相同 id 调用数量
@return err   表示 job 的执行结果（如失败）

关键特性说明：

1. 相同 id 并发调用 target：
  - job 只会被执行一次
  - 所有“成功参与本次执行”的调用：
  - 返回相同的 count
  - 返回相同的 err

2. 不同 id：
  - 互不影响，可以并行执行

3. ctx 被取消：
  - 当前调用应立即返回
  - 不应影响其他调用
  - 不应计入 count

4. job 返回 error 或 panic：
  - 所有仍在等待的调用返回 error

5. 相同 id 串行调用：
  - 每次都应独立执行 job
  - 每次返回 count = 1

注意：
- job 的执行时间不固定
- 不允许依赖 sleep 或时间假设
*/

// 用于协调相同 ID 的并发调用
type call struct {
	wg  sync.WaitGroup
	err error

	// 计数相关
	mu         sync.Mutex
	count      int // 当前正在等待的调用数量
	finalCount int // Job 结束瞬间的计数快照

	// 通知通道，用于替代 wg 方便和 ctx.Done() 做 select
	done chan struct{}
}

// 全局状态存储
var (
	// 保护 gMap 的互斥锁
	gMu sync.Mutex
	// 存储正在执行中的任务
	gMap = make(map[string]*call)
)

func test() {
	n := 10000
	var mu sync.Mutex
	num := 0
	for i := 0; i < n; i++ {
		go func() {
			mu.Lock()
			tmp := num
			mu.Unlock()
			tmp++
			mu.Lock()
			num = tmp
			mu.Unlock()
		}()
	}
	fmt.Println(num)
}

//方式二
//func target(ctx context.Context, id string, job func(context.Context) error) (count int, err error) {
//	//不管是否相同还是不同id先抢锁
//	gMu.Lock()
//	if gMap == nil {
//		gMap = make(map[string]*call)
//	}
//	c,ok := gMap[id]
//	if !ok {
//		//1.如果id不存在 -- leader
//		c = &call{
//			doneCh:make(chan struct{}),
//			count:1,
//		}
//		gMap[id] = c
//		gMu.Unlock()
//		//3.后台线程执行job
//		go func(){
//			defer func(){
//				if r := recover();r != nil{
//					c.err = fmt.Errorf("panic: %v", r)
//				}
//				gMu.Lock()
//				delete(gMap,id)
//				gMu.Unlock()
//
//				c.mu.Lock()
//				c.finalCount = c.count
//				c.mu.Unlock()
//
//				close(c.doneCh)
//			}()
//			c.err = job(context.Background())
//		}()
//	}else{
//		//如果id已存在
//		//follower线程增加count数量
//		c.mu.Lock()
//		c.count++
//		c.mu.Unlock()
//
//		gMu.Unlock()
//	}
//	//5.主线程等待job执行完
//	select{
//	case<-c.doneCh:
//		//已经执行完成
//		return c.finalCount,c.err
//	case<-ctx.Done():
//		//取消
//		c.mu.Lock()
//		c.count--
//		c.mu.Unlock()
//		return 0,ctx.Err()
//	}
//}

func target(ctx context.Context, id string, job func(context.Context) error) (count int, err error) {
	gMu.Lock()
	c, ok := gMap[id]
	if !ok {
		// === 我是 Leader (第一个发起者) ===
		c = &call{
			done: make(chan struct{}),
		}
		gMap[id] = c
		gMu.Unlock() // 释放全局锁，允许其他相同 ID 的请求加入等待

		// 在后台执行 Job
		go func() {
			// 处理 Panic，确保即使 Crash 也能通知等待者
			defer func() {
				if r := recover(); r != nil {
					c.err = fmt.Errorf("panic: %v", r)
				}

				// 1：先从 Map 中移除。
				// 确保 Job 结束后进来的新请求会启动全新的 Job，而不是加入这个已完成的组。
				gMu.Lock()
				delete(gMap, id)
				gMu.Unlock()

				// 2：快照当前的计数。
				c.mu.Lock()
				c.finalCount = c.count
				c.mu.Unlock()

				// 3：广播完成信号
				close(c.done)
			}()

			// 使用 Background Context 执行 Job。
			// 必须与当前调用者的 ctx 解绑，防止 Leader 取消导致 Job 中断从而影响 Follower。
			c.err = job(context.Background())
		}()
	} else {
		// Follower
		gMu.Unlock()
	}

	// === 注册与等待 ===
	// 1. 增加当前参与者计数
	c.mu.Lock()
	c.count++
	c.mu.Unlock()
	// 2. 等待 Job 完成 或 当前 Context 取消
	select {
	case <-ctx.Done():
		// 当前用户取消，退出计数
		c.mu.Lock()
		c.count--
		c.mu.Unlock()
		return 0, ctx.Err()

	case <-c.done:
		return c.finalCount, c.err
	}
}

//////////////////////////////////////////////
///////// 接下来的代码为测试代码，请勿修改 /////////
//////////////////////////////////////////////

// 用来模拟 job 执行次数
// 不要修改
var (
	counter     int
	counterLock sync.Mutex
)

// 模拟 job 的耗时（不固定）
// 不要修改
const (
	mockJobTimeout = 300 * time.Millisecond
	tolerate       = 30 * time.Millisecond
)

// mock job：计数 + 延时
// 不要修改
func mockJob(ctx context.Context) error {
	select {
	case <-time.After(mockJobTimeout):
	case <-ctx.Done():
		return ctx.Err()
	}

	counterLock.Lock()
	counter++
	counterLock.Unlock()
	return nil
}

// 相同 id 并发调用
// 不要修改
func testCaseSampleIdParallel() {
	counter = 0
	const (
		id     = "CBD225E1-B7D9-BE76-9735-1D0A9B62EE4D"
		repeat = 5
	)

	wg := sync.WaitGroup{}
	wg.Add(repeat)

	tStart := time.Now()
	for i := 0; i < repeat; i++ {
		go func() {
			ctx := context.Background()
			count, err := target(ctx, id, mockJob)
			wg.Done()
			if err != nil {
				panic(err)
			}
			if count != repeat {
				panic(fmt.Sprintln("[parallel] count:", count, "!= repeat:", repeat))
			}
		}()
	}

	wg.Wait()

	if counter != 1 {
		panic(fmt.Sprintln("[parallel] counter:", counter, "!= 1"))
	}

	if time.Since(tStart) > mockJobTimeout+tolerate {
		panic("[parallel] timeout")
	}
}

// 相同 id 串行调用
// 不要修改
func testCaseSampleIdSerial() {
	counter = 0
	const (
		id     = "3E5A5C8D-B254-383B-4F33-F6927578FD11"
		repeat = 2
	)

	tStart := time.Now()
	for i := 0; i < repeat; i++ {
		ctx := context.Background()
		count, err := target(ctx, id, mockJob)
		if err != nil {
			panic(err)
		}
		if count != 1 {
			panic(fmt.Sprintln("[serial] count:", count, "!= 1"))
		}
	}

	if counter != repeat {
		panic(fmt.Sprintln("[serial] counter:", counter, "!= repeat:", repeat))
	}

	if time.Since(tStart) > time.Duration(repeat)*mockJobTimeout+tolerate {
		panic("[serial] timeout")
	}
}

// 不同 id 并发调用
// 不要修改
func testCaseRandomId() {
	counter = 0

	ids := []string{
		"id-3", "id-3", "id-3",
		"id-2", "id-2",
		"id-1",
	}

	wg := sync.WaitGroup{}
	wg.Add(len(ids))

	tStart := time.Now()
	for _, id := range ids {
		id := id
		go func() {
			ctx := context.Background()
			count, err := target(ctx, id, mockJob)
			wg.Done()
			if err != nil {
				panic(err)
			}

			expected := map[string]int{
				"id-1": 1,
				"id-2": 2,
				"id-3": 3,
			}[id]

			if count != expected {
				panic(fmt.Sprintln("[random] id:", id, "count:", count, "!= expected:", expected))
			}
		}()
	}

	wg.Wait()

	if counter != 3 {
		panic(fmt.Sprintln("[random] counter:", counter, "!= 3"))
	}

	if time.Since(tStart) > 3*mockJobTimeout+tolerate {
		panic("[random] timeout")
	}
}

// 不要修改
func main() {
	const repeat = 50
	for i := 0; i < repeat; i++ {
		testCaseSampleIdParallel()
		testCaseSampleIdSerial()
		testCaseRandomId()
		fmt.Print("\r", i+1, "/", repeat, " ✔ ")
	}
	fmt.Println("\n🎉 All Tests Passed!")
}
