package lru

import (
	"testing"
)

func TestLRUCache(t *testing.T) {
	lru := Constructor(5)
	lru.Put(1, 100)

	if val := lru.Get(1); val != 100 {
		t.Errorf("Expected 100, got %d", val)
	}
}
