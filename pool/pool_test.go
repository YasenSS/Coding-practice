package pool_test

import (
	"coding-practice/pool"
	"fmt"
	"sync"
	"testing"
)

func TestPool(t *testing.T) {
	p := pool.NewPool(3)
	var wg sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg.Add(1)
		id := i
		p.Submit(func() {
			defer wg.Done()
			fmt.Printf("task %d running on goroutine pool\n", id)
		})
	}

	wg.Wait()
	p.Close()
}
