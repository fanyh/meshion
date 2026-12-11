package timer_test

import (
	"fmt"
	"time"

	"github.com/fanyh/meshion/timer"
)

// 帧驱动:业务每帧 Update 一次,单位 = 帧;量程 = 各级槽数之积 = 60×60×24 帧。
func ExampleQueue() {
	q := timer.NewQueue(0, 60, 60, 24)
	q.Add(3, 7)
	q.Add(1, 8)
	fmt.Println(q.Update(2))
	fmt.Println(q.Update(2))
	fmt.Println(q.Update(3))
	// Output:
	// [8]
	// []
	// [7]
}

// 持有者自己推进:at 是绝对时刻,轮不认钟;Len 归零即收摊。
func ExampleWheel() {
	w := timer.NewWheel(10 * time.Millisecond)
	start := time.Now()
	w.Timeout(20*time.Millisecond, func() { fmt.Println("end") })
	for w.Len() > 0 {
		time.Sleep(5 * time.Millisecond)
		w.Update(time.Since(start))
	}
	// Output:
	// end
}
