package util

import (
	"time"

	"kafka-ingestion-server/models"
)

// Batcher collects messages up to capacity or until tick channel signals.
type Batcher struct {
	capacity int
	buf      []*models.Message
	flushCh  chan struct{}
	ticker   *time.Ticker
	interval time.Duration
	mu       chan struct{}
}

func NewBatcher(capacity int, interval time.Duration) *Batcher {
	b := &Batcher{
		capacity: capacity,
		buf:      make([]*models.Message, 0, capacity),
		flushCh:  make(chan struct{}, 1),
		ticker:   time.NewTicker(interval),
		interval: interval,
		mu:       make(chan struct{}, 1),
	}
	return b
}

func (b *Batcher) Add(m *models.Message) bool {
	b.mu <- struct{}{}
	b.buf = append(b.buf, m)
	shouldFlush := len(b.buf) >= b.capacity
	<-b.mu
	return shouldFlush
}

func (b *Batcher) Flush() []*models.Message {
	b.mu <- struct{}{}
	cpy := make([]*models.Message, len(b.buf))
	copy(cpy, b.buf)
	b.buf = b.buf[:0]
	<-b.mu
	return cpy
}

func (b *Batcher) Tick() <-chan time.Time {
	return b.ticker.C
}

func (b *Batcher) Stop() {
	b.ticker.Stop()
}
