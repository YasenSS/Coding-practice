package singleflight

import (
	"fmt"
	"testing"
)

// 不要修改
func TestSingleflight(t *testing.T) {
	const repeat = 50
	for i := 0; i < repeat; i++ {
		testCaseSampleIdParallel()
		testCaseSampleIdSerial()
		testCaseRandomId()
		fmt.Print("\r", i+1, "/", repeat, " ✔ ")
	}
	fmt.Println("\n🎉 All Tests Passed!")
}
