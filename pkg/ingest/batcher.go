package ingest

import (
	"sync"
	"time"

	"github.com/walkerfunction/tikr/pkg/core"
)

// BatcherConfig controls batching behavior.
type BatcherConfig struct {
	MaxSize     int           // max ticks per batch before flush
	MaxLatency  time.Duration // max time before flush
}

// DefaultBatcherConfig returns sensible defaults.
func DefaultBatcherConfig() BatcherConfig {
	return BatcherConfig{
		MaxSize:    5000,
		MaxLatency: time.Millisecond,
	}
}

// timerCtl is the subset of *time.Timer the batcher needs. It is a seam so
// tests can substitute a controllable timer and fire the callback deterministically.
type timerCtl interface {
	Stop() bool
}

// Batcher accumulates ticks into micro-batches for efficient writes.
type Batcher struct {
	cfg     BatcherConfig
	flushFn func([]core.Tick) // called with each batch

	// afterFunc constructs the latency timer; defaults to time.AfterFunc.
	// Tests override it to drive the timer callback deterministically.
	afterFunc func(time.Duration, func()) timerCtl

	mu     sync.Mutex
	buf    []core.Tick
	timer  timerCtl
	gen    uint64 // batch generation; bumped on every flush so a stale timer callback no-ops
	closed bool
}

// NewBatcher creates a batcher that calls flushFn with each accumulated batch.
func NewBatcher(cfg BatcherConfig, flushFn func([]core.Tick)) *Batcher {
	return &Batcher{
		cfg:       cfg,
		flushFn:   flushFn,
		afterFunc: func(d time.Duration, f func()) timerCtl { return time.AfterFunc(d, f) },
		buf:       make([]core.Tick, 0, cfg.MaxSize),
	}
}

// Add adds a tick to the current batch.
func (b *Batcher) Add(tick core.Tick) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return
	}

	b.buf = append(b.buf, tick)

	// Start latency timer on first tick in batch. Capture the current
	// generation so the callback can detect if this batch was already flushed
	// (by a size-trigger or another flush) before the timer fired — a fired
	// timer cannot be cancelled by Stop(), so without this guard a stale
	// callback would flush the *next* batch prematurely and stop its timer.
	if len(b.buf) == 1 && b.cfg.MaxLatency > 0 {
		gen := b.gen
		b.timer = b.afterFunc(b.cfg.MaxLatency, func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			if b.closed || gen != b.gen {
				return // closed, or this timer belongs to an already-flushed batch
			}
			b.flushLocked()
		})
	}

	// Flush if batch is full
	if len(b.buf) >= b.cfg.MaxSize {
		b.flushLocked()
	}
}

// flushLocked flushes the current batch. Must be called with b.mu held.
// Releases the mutex during flushFn to avoid stalling producers, then re-acquires it.
func (b *Batcher) flushLocked() {
	if len(b.buf) == 0 {
		return
	}

	// Bump the generation first: this invalidates the current batch's timer
	// callback (whether or not Stop() below can still cancel it), so a timer
	// that already fired becomes a no-op instead of touching the next batch.
	b.gen++

	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}

	batch := b.buf
	b.buf = make([]core.Tick, 0, b.cfg.MaxSize)

	b.mu.Unlock()
	b.flushFn(batch)
	b.mu.Lock()
}

// Flush forces a flush of the current batch.
func (b *Batcher) Flush() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.flushLocked()
}

// Close flushes remaining ticks and marks the batcher as closed.
// Sets closed before flushing so no new ticks are accepted during
// the unlock window inside flushLocked.
func (b *Batcher) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	b.flushLocked()
}
