package timer

import (
	"strconv"
	"testing"
	"time"
)

type bwheel struct {
	w     *Wheel
	now   time.Duration
	count int
	fn    func()
}

func newBWheel() *bwheel {
	b := &bwheel{w: NewWheel(tick)}
	b.fn = func() { b.count++ }
	return b
}

func (b *bwheel) After(d uint64) { b.w.Timeout(b.now+time.Duration(d)*tick, b.fn) }
func (b *bwheel) Remove()        {}

func (b *bwheel) Step(adv uint64) int {
	b.now += time.Duration(adv) * tick
	b.count = 0
	b.w.Update(b.now)
	return b.count
}
func (b *bwheel) Far() uint64 { return 1 << 30 }

func BenchmarkWheel(b *testing.B) {
	ph := phases(10000)
	for _, n := range sizes() {
		s := strconv.Itoa(n)
		b.Run("Grow/"+s, func(b *testing.B) { grow(b, newBWheel, n, ph) })
		b.Run("Frame1/"+s, func(b *testing.B) { frame(b, newBWheel, n, 1, ph) })
		b.Run("Frame33/"+s, func(b *testing.B) { frame(b, newBWheel, n, 33, ph) })
		b.Run("Idle1/"+s, func(b *testing.B) { idle(b, newBWheel, n, 1) })
		b.Run("Idle33/"+s, func(b *testing.B) { idle(b, newBWheel, n, 33) })
		b.Run("Jump/"+s, func(b *testing.B) { frame(b, newBWheel, n, 1<<20, ph) })
	}
}
