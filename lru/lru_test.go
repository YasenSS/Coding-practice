package lru_test

import (
	"coding-practice/lru"
	"testing"
)

func TestLRUCache(t *testing.T) {
	lru := lru.NewLruCache(2, 2)
	lru.Put(1, 100)
	if val := lru.Get(1); val != 100 {
		t.Errorf("Expected 100, got %d", val)
	}
}
