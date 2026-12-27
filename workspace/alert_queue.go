package workspace

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Defaults for AlertQueue.
const (
	// DefaultAlertQueueSize bounds the alerts waiting to be sent. A failure
	// storm (every pipeline of a workspace failing at once) fits; a receiver
	// that hangs for good fills it, and the alerts past it are dropped and
	// logged rather than held without bound.
	DefaultAlertQueueSize = 256
	// DefaultAlertQueueSenders is how many alerts are sent at once, so one
	// hanging receiver does not hold up every alert behind it.
	DefaultAlertQueueSenders = 4
	// DefaultAlertSendTimeout bounds one alert end to end, every sender of a
	// fan-out included. Each sender bounds itself more tightly (the webhook
	// and the relay take about 10s); this is the backstop.
	DefaultAlertSendTimeout = 30 * time.Second
)

// ErrAlertQueueFull is returned for an alert the queue had no room for; the
// alert is dropped. ErrAlertQueueClosed is returned after Close.
var (
	ErrAlertQueueFull   = errors.New("failure alert queue full: alert dropped")
	ErrAlertQueueClosed = errors.New("failure alert queue closed: alert dropped")
)

// AlertQueue is a FailureAlerter that sends alerts off the caller's path: a
// worker's run report or config poll, or a sweep, records the failure and
// returns while the alert goes out from the queue's own goroutines, each
// under its own deadline. A receiver that hangs then delays nothing but its
// own alerts — it can no longer push the worker's poll past its time limit.
//
// Bounded, never blocking: an alert finding the queue full is dropped and
// AlertRunFailure says so (the caller logs it). On a normal path nothing is
// lost: Close sends what is queued before it returns, within its context.
type AlertQueue struct {
	next    FailureAlerter
	timeout time.Duration
	logger  *slog.Logger
	queue   chan queuedAlert
	done    sync.WaitGroup

	mu     sync.RWMutex
	closed bool
}

type queuedAlert struct {
	ctx context.Context
	f   RunFailure
}

// AlertQueueOptions configures NewAlertQueue; a zero field takes its default.
type AlertQueueOptions struct {
	Size        int
	Senders     int
	SendTimeout time.Duration
	Logger      *slog.Logger
}

// NewAlertQueue starts a queue in front of next. It returns nil for a nil
// next, so the result can be assigned to a service's Alerts as is (an
// untyped nil: no alerts). Call Close when shutting down.
func NewAlertQueue(next FailureAlerter, o AlertQueueOptions) *AlertQueue {
	if next == nil {
		return nil
	}
	size := o.Size
	if size <= 0 {
		size = DefaultAlertQueueSize
	}
	senders := o.Senders
	if senders <= 0 {
		senders = DefaultAlertQueueSenders
	}
	q := &AlertQueue{
		next:    next,
		timeout: o.SendTimeout,
		logger:  o.Logger,
		queue:   make(chan queuedAlert, size),
	}
	if q.timeout <= 0 {
		q.timeout = DefaultAlertSendTimeout
	}
	if q.logger == nil {
		q.logger = slog.New(slog.DiscardHandler)
	}
	for range senders {
		q.done.Go(q.send)
	}
	return q
}

// Alerter returns q as a FailureAlerter, or an untyped nil for a nil q, so a
// service's nil check still means "no alerts".
func (q *AlertQueue) Alerter() FailureAlerter {
	if q == nil {
		return nil
	}
	return q
}

// AlertRunFailure queues f and returns at once. The alert keeps ctx's values
// (the trace, the request's identity) but not its cancellation: the request
// that raised it is over by the time it is sent.
func (q *AlertQueue) AlertRunFailure(ctx context.Context, f RunFailure) error {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.closed {
		return ErrAlertQueueClosed
	}
	select {
	case q.queue <- queuedAlert{ctx: context.WithoutCancel(ctx), f: f}:
		return nil
	default:
		return ErrAlertQueueFull
	}
}

func (q *AlertQueue) send() {
	for a := range q.queue {
		ctx, cancel := context.WithTimeout(a.ctx, q.timeout)
		if err := q.next.AlertRunFailure(ctx, a.f); err != nil {
			q.logger.WarnContext(ctx, "failure alert", "kind", a.f.Kind, "id", a.f.ID, "run_id", a.f.RunID, "err", err)
		}
		cancel()
	}
}

// Close stops taking alerts and waits until the queued ones are sent, or
// until ctx ends; it then says how many were still queued (the ones being
// sent at that moment are not counted). Safe to call more than once.
func (q *AlertQueue) Close(ctx context.Context) error {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		close(q.queue)
	}
	q.mu.Unlock()

	sent := make(chan struct{})
	go func() {
		q.done.Wait()
		close(sent)
	}()
	select {
	case <-sent:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("failure alert queue: shut down with %d alerts still queued", len(q.queue))
	}
}
