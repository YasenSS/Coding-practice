
package lru

import (
	"time"
)

type Node struct {
	key, value int
	next, prev *Node
	updatetime time.Time
}

type LruCache struct {
	capacity, size int
	mp             map[int]*Node
	head, tail     *Node
	ttl            time.Duration
}

func NewLruCache(capacity int, ttlSeconds int) *LruCache {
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
