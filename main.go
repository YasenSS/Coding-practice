package main

import (
	"fmt"
	"time"
)

func main() {
	lru := NewLruCache(2, 2)
	lru.Put(3, 3)
	lru.Put(1, 1)
	fmt.Println(lru.Get(3))
	time.Sleep(3 * time.Second)
	fmt.Println(lru.Get(1))
	lru.Put(2, 2)
	fmt.Println(lru.Get(2))
}
