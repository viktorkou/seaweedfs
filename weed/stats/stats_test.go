package stats

import (
	"sync"
	"testing"
	"time"
)

func TestBytesInOutTotals(t *testing.T) {
	ss := NewServerStats()
	ss.foldBytes(time.Now())

	const writers, calls = 16, 1000
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < calls; j++ {
				BytesIn(3)
				BytesOut(5)
			}
		}()
	}
	wg.Wait()

	now := time.Now()
	ss.foldBytes(now)
	ss.foldBytes(now)

	for _, c := range []struct {
		name string
		dc   *DurationCounter
		want int64
	}{
		{"BytesIn", ss.BytesIn, writers * calls * 3},
		{"BytesOut", ss.BytesOut, writers * calls * 5},
	} {
		for _, rrc := range []*RoundRobinCounter{c.dc.MinuteCounter, c.dc.HourCounter, c.dc.DayCounter, c.dc.WeekCounter} {
			if got := rrc.Sum(); got != c.want {
				t.Errorf("%s: got %d, want %d", c.name, got, c.want)
			}
		}
	}
}

func BenchmarkBytesIn(b *testing.B) {
	go NewServerStats().Start()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			BytesIn(65536)
		}
	})
}
