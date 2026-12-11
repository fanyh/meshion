package timer

import (
	"math/rand"
	"strconv"
	"testing"
)

func phases(n int) []uint64 {
	rng := rand.New(rand.NewSource(1))
	p := make([]uint64, n)
	for i := range p {
		p[i] = uint64(rng.Int63n(1000))
	}
	return p
}

// Far 是“一时到不了”的距离,idle 基准把远期项定在这么远。
type btimer[T any] interface {
	*T
	After(d uint64)
	Remove()
	Step(adv uint64) int
	Far() uint64
}

type bqueue struct {
	q    *Queue
	now  uint64
	last uint64
}

func (b *bqueue) After(d uint64) {
	b.last = b.now + d
	b.q.Add(b.last, 0)
}

func (b *bqueue) Remove() { b.q.Remove(b.last, 0) }

func (b *bqueue) Step(adv uint64) int {
	b.now += adv
	return len(b.q.Update(b.now))
}

func (b *bqueue) Far() uint64 { return 1000*60*60 - 1 } // 量程差一格

func grow[T any, PT btimer[T]](b *testing.B, newT func() PT, n int, ph []uint64) {
	b.ReportAllocs()
	var x PT
	for i := 0; i < b.N; i++ {
		x = newT()
		for j := 0; j < n; j++ {
			x.After(1 + ph[j])
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/add")
}

func armRemove[T any, PT btimer[T]](b *testing.B, newT func() PT, n int, ph []uint64) {
	x := newT()
	for j := 0; j < n; j++ {
		x.After(1<<20 + ph[j])
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		x.After(1 + ph[i%len(ph)])
		x.Remove()
	}
}

func frame[T any, PT btimer[T]](b *testing.B, newT func() PT, n int, step uint64, ph []uint64) {
	x := newT()
	for j := 0; j < n; j++ {
		x.After(1 + ph[j])
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for k := x.Step(step); k > 0; k-- {
			x.After(1 + ph[(i+k)%len(ph)])
		}
	}
	b.ReportMetric(min(float64(n), float64(n)*float64(step)/1000), "fires/op~")
}

func idle[T any, PT btimer[T]](b *testing.B, newT func() PT, n int, step uint64) {
	x := newT()
	far := x.Far()
	refill := func() {
		for j := 0; j < n; j++ {
			x.After(far - uint64(j))
		}
	}
	var now uint64
	refill()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		now += step
		if now >= far/2 {
			x, now = newT(), 0
			refill()
		}
		x.Step(step)
	}
}

func sizes() []int { return []int{10, 100, 1000, 10000} }

func BenchmarkQueue(b *testing.B) {
	// 刻度 {1000,60,60}:首表一格一个时刻、共 1000 格,量程 360 万
	newT := func() *bqueue { return &bqueue{q: NewQueue(0, 1000, 60, 60)} }
	ph := phases(10000)
	for _, n := range sizes() {
		s := strconv.Itoa(n)
		b.Run("Grow/"+s, func(b *testing.B) { grow(b, newT, n, ph) })
		b.Run("ArmRemove/"+s, func(b *testing.B) { armRemove(b, newT, n, ph) })
		b.Run("Frame1/"+s, func(b *testing.B) { frame(b, newT, n, 1, ph) })
		b.Run("Frame33/"+s, func(b *testing.B) { frame(b, newT, n, 33, ph) })
		b.Run("Idle1/"+s, func(b *testing.B) { idle(b, newT, n, 1) })
		b.Run("Idle33/"+s, func(b *testing.B) { idle(b, newT, n, 33) })
		b.Run("Jump/"+s, func(b *testing.B) { frame(b, newT, n, 1<<20, ph) })
	}
}
