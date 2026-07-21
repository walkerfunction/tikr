package ingest

import (
	"sync"
	"testing"
	"time"

	"github.com/walkerfunction/tikr/pkg/core"
)

// fakeTimer is a controllable timerCtl for deterministic timer-race tests.
// Its callback is fired manually via fire(), simulating the timer expiring.
type fakeTimer struct {
	fn      func()
	mu      sync.Mutex
	stopped bool
}

func (f *fakeTimer) Stop() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	was := f.stopped
	f.stopped = true
	return !was
}

func (f *fakeTimer) fire() { f.fn() }

func collectFlushes() (func([]core.Tick), func() [][]core.Tick) {
	var mu sync.Mutex
	var flushed [][]core.Tick
	fn := func(batch []core.Tick) {
		mu.Lock()
		flushed = append(flushed, batch)
		mu.Unlock()
	}
	get := func() [][]core.Tick {
		mu.Lock()
		defer mu.Unlock()
		out := make([][]core.Tick, len(flushed))
		copy(out, flushed)
		return out
	}
	return fn, get
}

func TestBatcher_FlushOnExplicitFlush(t *testing.T) {
	fn, get := collectFlushes()
	b := NewBatcher(BatcherConfig{MaxSize: 100, MaxLatency: time.Hour}, fn)

	b.Add(core.Tick{TimestampNs: 1})
	b.Add(core.Tick{TimestampNs: 2})
	b.Flush()

	if got := get(); len(got) != 1 || len(got[0]) != 2 {
		t.Fatalf("explicit Flush: want 1 batch of 2, got %#v", got)
	}
}

func TestBatcher_EmptyFlushIsNoop(t *testing.T) {
	fn, get := collectFlushes()
	b := NewBatcher(BatcherConfig{MaxSize: 100, MaxLatency: time.Hour}, fn)

	b.Flush() // nothing buffered
	b.Close() // nothing buffered

	if got := get(); len(got) != 0 {
		t.Fatalf("empty Flush/Close should not flush, got %d batches", len(got))
	}
}

func TestBatcher_CloseDropsSubsequentAdds(t *testing.T) {
	fn, get := collectFlushes()
	b := NewBatcher(BatcherConfig{MaxSize: 100, MaxLatency: time.Hour}, fn)

	b.Add(core.Tick{TimestampNs: 1})
	b.Close() // flushes [1]
	b.Add(core.Tick{TimestampNs: 2})
	b.Add(core.Tick{TimestampNs: 3})
	b.Flush() // must be a no-op — closed

	got := get()
	total := 0
	for _, batch := range got {
		total += len(batch)
	}
	if total != 1 {
		t.Fatalf("adds after Close must be dropped: flushed %d ticks, want 1", total)
	}
}

// TestBatcher_StaleTimerDoesNotFlushNextBatch is the regression test for the
// timer/flush race: a latency timer that already fired cannot be cancelled by
// Stop(), so its late callback must not flush (and stop the timer of) the NEXT
// batch. The generation guard makes the stale callback a no-op.
func TestBatcher_StaleTimerDoesNotFlushNextBatch(t *testing.T) {
	fn, get := collectFlushes()
	b := NewBatcher(BatcherConfig{MaxSize: 2, MaxLatency: time.Hour}, fn)

	var timers []*fakeTimer
	b.afterFunc = func(_ time.Duration, f func()) timerCtl {
		ft := &fakeTimer{fn: f}
		timers = append(timers, ft)
		return ft
	}

	// Batch A: tick #1 arms timer A; tick #2 fills MaxSize → size-flush of [1,2].
	b.Add(core.Tick{TimestampNs: 1}) // arms timers[0] (gen 0)
	b.Add(core.Tick{TimestampNs: 2}) // size-flush → gen bumped to 1

	// Batch B: tick #3 arms timer B (gen 1).
	b.Add(core.Tick{TimestampNs: 3}) // arms timers[1]

	if got := get(); len(got) != 1 {
		t.Fatalf("precondition: want 1 flush (the size-flush), got %d", len(got))
	}

	// Timer A fires LATE (it belongs to the already-flushed batch A). With the
	// generation guard this must be a no-op — it must NOT flush batch B.
	timers[0].fire()

	if got := get(); len(got) != 1 {
		t.Fatalf("stale timer A caused a premature flush of batch B: got %d flushes, want 1", len(got))
	}

	// Timer B is still live → firing it flushes batch B ([3]).
	timers[1].fire()

	got := get()
	if len(got) != 2 {
		t.Fatalf("timer B did not flush batch B: got %d flushes, want 2", len(got))
	}
	if len(got[1]) != 1 || got[1][0].TimestampNs != 3 {
		t.Fatalf("batch B contents wrong: %#v", got[1])
	}
}

// TestBatcher_NoLostTicksUnderConcurrency stresses the flush path: many
// producers add concurrently while size- and latency-flushes overlap a slow
// flushFn. Every tick must land in exactly one flushed batch. Run with -race.
func TestBatcher_NoLostTicksUnderConcurrency(t *testing.T) {
	var mu sync.Mutex
	total := 0
	b := NewBatcher(BatcherConfig{MaxSize: 4, MaxLatency: time.Millisecond}, func(batch []core.Tick) {
		time.Sleep(150 * time.Microsecond) // widen the unlock window
		mu.Lock()
		total += len(batch)
		mu.Unlock()
	})

	const producers = 8
	const perProducer = 1500
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := 0; i < perProducer; i++ {
				b.Add(core.Tick{TimestampNs: uint64(base*perProducer + i)})
			}
		}(p)
	}
	wg.Wait()
	b.Close()

	mu.Lock()
	defer mu.Unlock()
	if want := producers * perProducer; total != want {
		t.Fatalf("lost ticks under concurrency: flushed %d, added %d", total, want)
	}
}
