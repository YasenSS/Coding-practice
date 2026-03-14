package lru

import (
	"time"
)

type Node struct {
	key, value int
	prev, next *Node
	updateTime time.Time
}

type LRUCache struct {
	size, capacity int
	head, tail     *Node
	mp             map[int]*Node
}

func Constructor(capacity int) *LRUCache {
	lru := &LRUCache{
		capacity: capacity,
		size:     0,
		head:     &Node{},
		tail:     &Node{},
		mp:       make(map[int]*Node),
	}
	lru.head.next = lru.tail
	lru.tail.prev = lru.head
	return lru
}

func (this *LRUCache) Get(key int) int {
	if node, ok := this.mp[key]; ok {
		this.breakNode(node)
		this.moveTohead(node)
		return node.value
	}
	return -1
}
func (this *LRUCache) Put(key int, value int) {
	if node, ok := this.mp[key]; ok {
		this.breakNode(node)
		this.moveTohead(node)
		node.value = value
		return
	} else {
		node := &Node{
			key:   key,
			value: value,
		}
		this.mp[key] = node
		this.moveTohead(node)
		this.size++
	}
	if this.size > this.capacity {
		this.delTailNode()
	}
}

func (this *LRUCache) breakNode(node *Node) {
	node.prev.next = node.next
	node.next.prev = node.prev
}
func (this *LRUCache) delTailNode() {
	if this.size > this.capacity {
		taiNode := this.tail.prev
		this.breakNode(taiNode)
		delete(this.mp, taiNode.key)
		this.size--
	}
}
func (this *LRUCache) moveTohead(node *Node) {
	this.head.next.prev = node
	node.next = this.head.next
	node.prev = this.head
	this.head.next = node
}
