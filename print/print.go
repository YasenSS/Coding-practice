package print

import (
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/panjf2000/ants/v2"
)

// 1. 打印cat - dog - fish
func test1() {
	var wg sync.WaitGroup
	wg.Add(3)
	chan1 := make(chan int)
	chan2 := make(chan int)
	chan3 := make(chan int)
	go func() {
		defer wg.Done()
		for {
			<-chan1
			time.Sleep(time.Second)
			fmt.Println("cat")
			chan2 <- 1
		}
	}()
	go func() {
		for {
			<-chan2
			time.Sleep(time.Second)
			fmt.Println("fish")
			chan3 <- 1
		}
	}()
	go func() {
		for {
			<-chan3
			time.Sleep(time.Second)
			fmt.Println("dog")
			chan1 <- 1
		}
	}()
	chan1 <- 1
	wg.Wait()
}

// 2. A 1 B 2 C 3交替打印 100次
func test2() {
	chan1 := make(chan int, 1)
	chan2 := make(chan int, 1)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 'A'; i <= 'Z'; i++ {
			<-chan1
			fmt.Println(string(i))
			chan2 <- 1
		}
		return
	}()

	go func() {
		defer wg.Done()
		for i := 1; i <= 26; i++ {
			<-chan2
			fmt.Println(i)
			chan1 <- 1
		}
		return
	}()
	chan1 <- 1
	wg.Wait()
}

//3. 5个协程从0打印到1000
// var num int
// func test3(){
// 	arr := make([]chan int,5)
// 	for i := 0;i < 5; i++{
// 		arr[i] = make(chan int)
// 	}
// 	for i := 0;i < 5; i++{
// 		go Print(arr[i],i)
// 	}
// 	num = 0
// 	for i := 0;i < 1000; i++{
// 		for j := 0;j < 5; j++{
// 			arr[j]<-num
// 			num++
// 		}
// 	}
// }
// func Print(ch chan int,i int){
// 	for num <= 1000{
// 		fmt.Printf("goroutine %d 打印 %d:\n",i,<-ch)
// 	}
// }

func test3() {
	const (
		nGoroutines = 5
		maxNum      = 1000
	)
	// 创建带缓冲的channel环形队列（避免死锁）
	channels := make([]chan int, nGoroutines)
	for i := range channels {
		channels[i] = make(chan int, 1) // 缓冲大小为1防止阻塞
	}
	var wg sync.WaitGroup
	wg.Add(nGoroutines)
	// 启动5个协程形成处理环
	for i := 0; i < nGoroutines; i++ {
		go func(id int) {
			defer wg.Done()
			myChan := channels[id]
			nextChan := channels[(id+1)%nGoroutines] // 环形下一个节点

			for {
				n := <-myChan // 等待令牌
				if n > maxNum {
					// 传递终止信号并退出
					nextChan <- n + 1
					return
				}

				fmt.Printf("goroutine %d 打印 %d\n", id, n)
				nextChan <- n + 1 // 传递递增后的值
			}
		}(i)
	}

	// 初始化令牌（从0开始）
	channels[0] <- 0
	wg.Wait()
}

// 4. 下面的输出是什么?
func test4() {
	doAppend := func(s []int) {
		s = append(s, 1)
		printlencap(s)
	}
	s := make([]int, 8, 8)
	doAppend(s[:4])

	printlencap(s)
	doAppend(s)
	printlencap(s)
}
func printlencap(s []int) {
	fmt.Println(s)
	fmt.Printf("len=%d cap=%d \n", len(s), cap(s))
}

// 5. 10个生产5个消费
func producer(id int, dataCh chan<- int, wg *sync.WaitGroup) {
	defer wg.Done()            // 协程结束时通知 WaitGroup
	for i := 0; i < 100; i++ { // 每个生产者生成 100 个数字（10×100=1000）
		num := id*100 + i // 生成唯一数字（如：生产者0生成 0~99）
		dataCh <- num     // 发送数据到 channel
	}
}
func consumer(id int, dataCh <-chan int, wg *sync.WaitGroup) {
	defer wg.Done()
	for num := range dataCh { // 循环读取直到 channel 关闭
		fmt.Printf("消费者%d: 消费数字 %d\n", id, num)
	}
}
func test5() {
	const (
		producerCount = 10
		consumerCount = 5
	)
	dataCh := make(chan int, 50)
	var producerWg, consumerWg sync.WaitGroup

	producerWg.Add(producerCount)
	for i := 0; i < producerCount; i++ {
		go producer(i, dataCh, &producerWg)
	}
	consumerWg.Add(consumerCount)
	for i := 0; i < consumerCount; i++ {
		go consumer(i, dataCh, &consumerWg)
	}

	// 关键修复：等待生产者完成后再关闭 channel
	go func() {
		producerWg.Wait() // 等待所有生产者结束
		close(dataCh)     // 安全关闭 channel
	}()

	consumerWg.Wait() // 等待消费者处理完剩余数据
	fmt.Println("所有任务完成")
}

// 6. 输出随机数，通过协程（goroutine）和
// 通道（channel）实现多个协程执行随机数加法，最后输出其中最大值
func test6() {
	rand.Seed(time.Now().UnixNano())
	const nGoroutines = 10
	dataCh := make(chan int)
	for i := 0; i < nGoroutines; i++ {
		go func() {
			a := rand.Intn(100)
			b := rand.Intn(100)
			sum := a + b
			dataCh <- sum
		}()
	}
	ret := 0
	for i := 0; i < nGoroutines; i++ {
		cur := <-dataCh
		if cur > ret {
			ret = cur
		}
	}
	fmt.Println(ret)
}

// 7. 使用两个goroutine交替打印1-100之间的奇数和偶数, 输出时按照从小到大输出
func test7() {
	chan1 := make(chan int)
	chan2 := make(chan int)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 1; i <= 100; i += 2 {
			<-chan1
			// time.Sleep(time.Second)
			fmt.Println(i)
			chan2 <- 1
		}
	}()
	go func() {
		defer wg.Done()
		for i := 2; i <= 100; i += 2 {
			<-chan2
			// time.Sleep(time.Second)
			fmt.Println(i)
			if i < 100 {
				chan1 <- 1
			}
		}
	}()
	chan1 <- 1
	wg.Wait()
}

// 8.创建10个goroutine,id分别是0,1,2,3...9，每个goroutine只能打印最后一位是自己id号的数字，
// 例如: 3号只能打印3, 13, 23, 33...编写一个程序，依次打印1-10000
//
//	a. 方式一、通过多个channel的方式实现，并且使用context来关闭channel
func print(wg *sync.WaitGroup, id int, ch chan int, nextCh chan int) {
	defer wg.Done()
	for num := range ch {
		fmt.Printf("g %d print:%d\n", id, num)
		num += 1
		if num == 10001 {
			break
		}
		nextCh <- num
	}
	close(nextCh)
}
func test8_1() {
	const (
		n     = 10
		num   = 10000
		goNum = 10
	)
	var (
		wg sync.WaitGroup
	)
	channels := make([]chan int, goNum)
	for i := 0; i < goNum; i++ {
		channels[i] = make(chan int)
	}
	wg.Add(goNum)
	for i := 0; i < goNum; i++ {
		nextCh := channels[(i+1)%goNum]
		go print(&wg, i, channels[i], nextCh)
	}
	channels[1] <- 1
	wg.Wait()
}

//   b. 方式二、通过锁+条件变量的方式来判断是否能够打印						 2.2****

func test8_2() {
	const (
		maxnum  = 10000
		workers = 10
	)
	var (
		mu      sync.Mutex
		cond    = sync.NewCond(&mu)
		current int
		wg      sync.WaitGroup
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(workerid int) {
			defer wg.Done()
			mu.Lock()
			defer mu.Unlock()
			for current < maxnum {
				for current < maxnum && (current+1)%10 != workerid {
					cond.Wait()
				}
				if current >= maxnum {
					return
				}
				current++
				fmt.Printf("%d,worker %d\n", current, workerid)
				cond.Broadcast()
			}
		}(i)
	}
	wg.Wait()
	fmt.Println("finish")
}

// 9. context的使用
//   a. 四种context的方法的使用 ，例如：context.WithValue的使用

// 10.  协程池的使用。有 100 个 相同的job函数需要执行，请实现一个程序，最多只有 5 个协程在并发运行。
func test10() {
	const (
		taskCount    = 20 // 总任务数
		maxGoroutine = 5  // 协程池最大并发数
	)
	var wg sync.WaitGroup

	// 1. 创建协程池（容量为 maxGoroutine）
	pool, _ := ants.NewPool(maxGoroutine)
	defer pool.Release() // 程序结束时释放资源

	// 2. 定义任务函数
	task := func(i int) {
		defer wg.Done()
		fmt.Printf("任务 %d 开始\n", i)
		time.Sleep(500 * time.Millisecond) // 模拟任务执行耗时
		fmt.Printf("任务 %d 完成\n", i)
	}

	// 3. 提交任务到协程池
	for i := 0; i < taskCount; i++ {
		wg.Add(1)
		i := i                   // 避免闭包捕获同一变量
		_ = pool.Submit(func() { // 提交任务到池
			task(i)
		})
	}

	// 4. 等待所有任务完成
	wg.Wait()
	fmt.Println("所有任务执行完毕")
	fmt.Printf("运行中协程数: %d\n", pool.Running()) // 输出当前活跃协程数[2,6](@ref)
}

// 11. 写一个闭包 ，闭包的作用？
func counter() func() int {
	i := 0 // 这个变量 i 被下面的匿名函数捕获了

	// 返回一个匿名函数
	return func() int {
		i++ // 它可以访问并修改外部的 i
		return i
	}
}
func test11() {
	// 创建第一个计数器实例
	// nextNum 是一个函数，它包含了对 i 的引用
	nextNum := counter()

	fmt.Println("计数器 1:", nextNum()) // 输出: 1
	fmt.Println("计数器 1:", nextNum()) // 输出: 2
	fmt.Println("计数器 1:", nextNum()) // 输出: 3

	fmt.Println("---")

	// 创建第二个计数器实例
	// 注意：newNextNum 有它自己独立的 i 变量，互不影响
	newNextNum := counter()
	fmt.Println("计数器 2:", newNextNum()) // 输出: 1
	fmt.Println("计数器 1:", nextNum())    // 输出: 4 (原来的计数器还在继续)
}
