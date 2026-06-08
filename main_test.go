package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetrySender_Recovery(t *testing.T) {
	// Reset metrics
	atomic.StoreInt64(&metricEnqueueFailedSpans, 0)
	atomic.StoreInt64(&metricSendFailedSpans, 0)
	atomic.StoreInt64(&metricSentSpans, 0)

	queue := NewBoundedQueue(10)
	dest := &Destination{healthy: false} // Start unhealthy
	sender := NewRetrySender(queue, dest)
	sender.backoff = 2 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup

	sender.Start(ctx, &wg)

	// Enqueue 5 spans
	for i := 1; i <= 5; i++ {
		span := Span{ID: fmt.Sprintf("span-%d", i)}
		if !queue.Enqueue(span) {
			t.Errorf("failed to enqueue span-%d", i)
		}
	}

	// Wait for retries to start
	time.Sleep(10 * time.Millisecond)

	// Recover destination
	dest.mu.Lock()
	dest.healthy = true
	dest.mu.Unlock()

	// Wait for processing
	time.Sleep(50 * time.Millisecond)

	cancel()
	wg.Wait()

	// Verify all 5 spans were sent successfully
	sent := atomic.LoadInt64(&metricSentSpans)
	if sent != 5 {
		t.Errorf("expected 5 spans to be sent, got %d", sent)
	}

	// Verify no spans were dropped/failed
	enqueueFailed := atomic.LoadInt64(&metricEnqueueFailedSpans)
	if enqueueFailed != 0 {
		t.Errorf("expected 0 enqueue failed spans, got %d", enqueueFailed)
	}

	sendFailed := atomic.LoadInt64(&metricSendFailedSpans)
	if sendFailed != 0 {
		t.Errorf("expected 0 send failed spans, got %d", sendFailed)
	}
}