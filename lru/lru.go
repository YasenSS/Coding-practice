package lru

import (
	"time"
)

type Node struct {
	key, value int
	next, prev *Node
	updatetime time.Time //具体的时间戳
}

type LruCache struct {
	capacity, size int
	mp             map[int]*Node
	head, tail     *Node
	ttl            time.Duration // 持续的时长
}

func NewLruCache(capacity int, ttlSeconds int) *LruCache {
	//ttlSeconds -- 设置能存活的秒数
	lru := LruCache{
		mp:       make(map[int]*Node),
		capacity: capacity,
		size:     0,
		ttl:      time.Duration(ttlSeconds) * time.Second,
		head:     &Node{},
		tail:     &Node{},
	}
	lru.head.next = lru.tail
	lru.tail.prev = lru.head
	return &lru
}

func (this *LruCache) Get(key int) int {
	if node, ok := this.mp[key]; ok {
		//过期删除
		// 【time 用法 4】：time.Since() 函数
		// 它的作用是计算“从参数指定的时间点（node.updatetime），到当前时刻（Now），一共经过了多长时间”。
		// 返回值也是一个 time.Duration。如果这个经过的时间 >= 设定的 ttl，说明过期了。
		if time.Since(node.updatetime) >= this.ttl {
			this.breakNode(node)
			delete(this.mp, node.key)
			this.size--
			return -1
		}
		node.updatetime = time.Now()
		this.breakNode(node)
		this.moveToHead(node)
		return node.value
	}
	return -1
}
func (this *LruCache) Put(key, value int) {
	if node, ok := this.mp[key]; ok {
		node.value = value
		node.updatetime = time.Now()

		this.breakNode(node)
		this.moveToHead(node)
	} else {
		node := &Node{
			key:        key,
			value:      value,
			updatetime: time.Now(),
		}
		this.moveToHead(node)
		this.mp[key] = node
		this.size++
		if this.size > this.capacity {
			this.delTailNode()
		}
	}
}

func (this *LruCache) moveToHead(node *Node) {
	node.next = this.head.next
	this.head.next.prev = node

	node.prev = this.head
	this.head.next = node
}
func (this *LruCache) delTailNode() {
	tailNode := this.tail.prev
	tailNode.prev.next = this.tail
	this.tail.prev = tailNode.prev
	this.size--
	delete(this.mp, tailNode.key)
}

func (this *LruCache) breakNode(node *Node) {
	node.prev.next = node.next
	node.next.prev = node.prev
}

// To execute Go code, please declare a func main() in a package "main"
// The TestCase is shown below
// Input : 1 2
// Output : 3
