package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

// Span represents a trace span.
type Span struct {
	ID string
}

// Error types
var (
	ErrPermanent = errors.New("permanent error")
	ErrRetriable = errors.New("retriable error (backpressure)")
)

// Metrics
var (
	metricEnqueueFailedSpans int64
	metricSendFailedSpans    int64
	metricSentSpans          int64
)

// BoundedQueue manages the buffer of spans.
type BoundedQueue struct {
	mu          sync.Mutex
	capacity    int
	items       []Span
	inFlight    int // Spans currently being sent/retried
	cond        *sync.Cond
	isClosed    bool
}

func NewBoundedQueue(capacity int) *BoundedQueue {
	q := &BoundedQueue{
		capacity: capacity,
		items:    make([]Span, 0, capacity),
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// Enqueue adds a span to the queue if capacity allows.
// Capacity is checked against items in queue + in-flight items to prevent buffer exhaustion false-positives.
func (q *BoundedQueue) Enqueue(span Span) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.items)+q.inFlight >= q.capacity {
		atomic.AddInt64(&metricEnqueueFailedSpans, 1)
		log.Printf("[Metric] otelcol_exporter_enqueue_failed_spans: dropped span %s (queue capacity reached)", span.ID)
		return false
	}

	q.items = append(q.items, span)
	q.cond.Signal()
	return true
}

// Dequeue retrieves a span from the queue and marks it as in-flight.
func (q *BoundedQueue) Dequeue(ctx context.Context) (Span, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for len(q.items) == 0 && !q.isClosed {
		if ctx.Err() != nil {
			return Span{}, false
		}
		q.mu.Unlock()
		select {
		case <-ctx.Done():
			return Span{}, false
		case <-time.After(10 * time.Millisecond):
		}
		q.mu.Lock()
	}

	if q.isClosed || len(q.items) == 0 {
		return Span{}, false
	}

	span := q.items[0]
	q.items = q.items[1:]
	q.inFlight++
	return span, true
}

// ReleaseInFlight decrements the in-flight count when a span is fully processed (sent or permanently failed).
func (q *BoundedQueue) ReleaseInFlight() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.inFlight--
}

// Size returns the total number of spans in the queue and in-flight.
func (q *BoundedQueue) Size() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items) + q.inFlight
}

// Destination represents the downstream service.
type Destination struct {
	mu            sync.Mutex
	healthy       bool
	receivedSpans []Span
}

func (d *Destination) Send(span Span) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if !d.healthy {
		return ErrRetriable
	}

	if len(span.ID) >= 4 && span.ID[:4] == "err-" {
		return ErrPermanent
	}

	d.receivedSpans = append(d.receivedSpans, span)
	atomic.AddInt64(&metricSentSpans, 1)
	return nil
}

// RetrySender manages sending with retries and backoff.
type RetrySender struct {
	queue       *BoundedQueue
	destination *Destination
	maxRetries  int
	backoff     time.Duration
}

func NewRetrySender(queue *BoundedQueue, dest *Destination) *RetrySender {
	return &RetrySender{
		queue:       queue,
		destination: dest,
		maxRetries:  5,
		backoff:     10 * time.Millisecond,
	}
}

func (rs *RetrySender) Start(ctx context.Context, wg *sync.WaitGroup) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				span, ok := rs.queue.Dequeue(ctx)
				if !ok {
					return
				}

				err := rs.sendWithRetry(ctx, span)
				if err != nil {
					atomic.AddInt64(&metricSendFailedSpans, 1)
					log.Printf("[Metric] otelcol_exporter_send_failed_spans: span %s failed permanently: %v", span.ID, err)
				}
				rs.queue.ReleaseInFlight()
			}
		}
	}()
}

func (rs *RetrySender) sendWithRetry(ctx context.Context, span Span) error {
	backoff := rs.backoff
	for i := 0; i < rs.maxRetries; i++ {
		err := rs.destination.Send(span)
		if err == nil {
			return nil
		}

		if errors.Is(err, ErrPermanent) {
			return err
		}

		// Retriable error: wait and retry
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
			backoff *= 2
		}
	}

	return fmt.Errorf("max retries exceeded: %w", ErrRetriable)
}

func main() {
	fmt.Println("Hello, Bounty Hunter! Running OpenTelemetry Collector Exporter Simulation...")

	queue := NewBoundedQueue(10)
	dest := &Destination{healthy: false}
	sender := NewRetrySender(queue, dest)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup

	sender.Start(ctx, &wg)

	// Enqueue spans during backpressure
	for i := 1; i <= 5; i++ {
		span := Span{ID: fmt.Sprintf("span-%d", i)}
		queue.Enqueue(span)
	}

	// Enqueue a permanent error span
	queue.Enqueue(Span{ID: "err-span-6"})

	time.Sleep(50 * time.Millisecond)

	// Recover destination
	dest.mu.Lock()
	dest.healthy = true
	dest.mu.Unlock()

	// Enqueue more spans
	for i := 7; i <= 10; i++ {
		span := Span{ID: fmt.Sprintf("span-%d", i)}
		queue.Enqueue(span)
	}

	time.Sleep(200 * time.Millisecond)

	cancel()
	wg.Wait()

	fmt.Printf("Sent: %d, Enqueue Failed: %d, Send Failed: %d\n",
		atomic.LoadInt64(&metricSentSpans),
		atomic.LoadInt64(&metricEnqueueFailedSpans),
		atomic.LoadInt64(&metricSendFailedSpans),
	)
}