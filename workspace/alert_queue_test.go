package workspace_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// blockingAlerter holds every alert until release is closed (or its context
// ends), recording what it was sent and the context it was sent under.
type blockingAlerter struct {
	release chan struct{}
	mu      sync.Mutex
	sent    []string
	ctxErrs []error
	started chan struct{}
}

func newBlockingAlerter() *blockingAlerter {
	return &blockingAlerter{release: make(chan struct{}), started: make(chan struct{}, 64)}
}

func (b *blockingAlerter) AlertRunFailure(ctx context.Context, f workspace.RunFailure) error {
	b.started <- struct{}{}
	select {
	case <-b.release:
	case <-ctx.Done():
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sent = append(b.sent, f.RunID)
	b.ctxErrs = append(b.ctxErrs, ctx.Err())
	return ctx.Err()
}

func (b *blockingAlerter) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.sent)
}

func TestNewAlertQueue_NilSenderIsNoAlerts(t *testing.T) {
	q := workspace.NewAlertQueue(nil, workspace.AlertQueueOptions{})
	if q != nil {
		t.Fatalf("NewAlertQueue(nil) = %v, want nil", q)
	}
	if a := q.Alerter(); a != nil {
		t.Fatalf("Alerter() of a nil queue = %#v, want an untyped nil", a)
	}
}

// The caller returns at once while the receiver hangs, and the queued alert
// is still sent once the receiver answers.
func TestAlertQueue_DoesNotWaitForTheReceiver(t *testing.T) {
	b := newBlockingAlerter()
	q := workspace.NewAlertQueue(b, workspace.AlertQueueOptions{Senders: 1, Logger: slog.New(slog.DiscardHandler)})

	start := time.Now()
	if err := q.AlertRunFailure(context.Background(), workspace.RunFailure{RunID: "r1"}); err != nil {
		t.Fatalf("AlertRunFailure: %v", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("AlertRunFailure took %s with the receiver hanging, want an immediate return", d)
	}
	<-b.started
	close(b.release)
	if err := q.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if b.count() != 1 {
		t.Fatalf("sent = %d, want 1", b.count())
	}
}

// Ending the request that raised an alert does not cancel the alert.
func TestAlertQueue_OutlivesTheCallersContext(t *testing.T) {
	b := newBlockingAlerter()
	q := workspace.NewAlertQueue(b, workspace.AlertQueueOptions{Senders: 1, Logger: slog.New(slog.DiscardHandler)})

	ctx, cancel := context.WithCancel(context.Background())
	if err := q.AlertRunFailure(ctx, workspace.RunFailure{RunID: "r1"}); err != nil {
		t.Fatalf("AlertRunFailure: %v", err)
	}
	cancel()
	<-b.started
	close(b.release)
	if err := q.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if b.ctxErrs[0] != nil {
		t.Fatalf("the alert's context ended with the caller's: %v", b.ctxErrs[0])
	}
}

// Every alert has its own deadline, so a receiver that never answers frees
// its sender.
func TestAlertQueue_EachAlertHasADeadline(t *testing.T) {
	b := newBlockingAlerter() // never released
	q := workspace.NewAlertQueue(b, workspace.AlertQueueOptions{
		Senders: 1, SendTimeout: 20 * time.Millisecond, Logger: slog.New(slog.DiscardHandler),
	})
	for _, id := range []string{"r1", "r2"} {
		if err := q.AlertRunFailure(context.Background(), workspace.RunFailure{RunID: id}); err != nil {
			t.Fatalf("AlertRunFailure(%s): %v", id, err)
		}
	}
	if err := q.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if b.count() != 2 {
		t.Fatalf("attempted = %d, want 2", b.count())
	}
	for i, err := range b.ctxErrs {
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("alert %d ended with %v, want its deadline", i, err)
		}
	}
}

// Close sends everything queued before it returns: a normal shutdown loses
// no alert.
func TestAlertQueue_CloseDrains(t *testing.T) {
	var mu sync.Mutex
	var sent []string
	q := workspace.NewAlertQueue(alerterFunc(func(_ context.Context, f workspace.RunFailure) error {
		time.Sleep(time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		sent = append(sent, f.RunID)
		return nil
	}), workspace.AlertQueueOptions{Senders: 2, Logger: slog.New(slog.DiscardHandler)})
	for i := range 50 {
		if err := q.AlertRunFailure(context.Background(), workspace.RunFailure{RunID: string(rune('a' + i%26))}); err != nil {
			t.Fatalf("AlertRunFailure %d: %v", i, err)
		}
	}
	if err := q.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(sent) != 50 {
		t.Fatalf("sent = %d, want 50", len(sent))
	}
	if err := q.AlertRunFailure(context.Background(), workspace.RunFailure{RunID: "late"}); !errors.Is(err, workspace.ErrAlertQueueClosed) {
		t.Fatalf("after Close: %v, want ErrAlertQueueClosed", err)
	}
	if err := q.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// A full queue drops the alert and says so, instead of blocking the caller.
func TestAlertQueue_FullQueueDrops(t *testing.T) {
	b := newBlockingAlerter()
	q := workspace.NewAlertQueue(b, workspace.AlertQueueOptions{Size: 1, Senders: 1, Logger: slog.New(slog.DiscardHandler)})

	if err := q.AlertRunFailure(context.Background(), workspace.RunFailure{RunID: "in-flight"}); err != nil {
		t.Fatal(err)
	}
	<-b.started // the sender holds it; the queue is empty again
	if err := q.AlertRunFailure(context.Background(), workspace.RunFailure{RunID: "queued"}); err != nil {
		t.Fatal(err)
	}
	if err := q.AlertRunFailure(context.Background(), workspace.RunFailure{RunID: "dropped"}); !errors.Is(err, workspace.ErrAlertQueueFull) {
		t.Fatalf("third alert: %v, want ErrAlertQueueFull", err)
	}
	close(b.release)
	if err := q.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if strings.Join(b.sent, ",") != "in-flight,queued" {
		t.Fatalf("sent = %v, want in-flight,queued", b.sent)
	}
}

// A shutdown that cannot wait for a hanging receiver returns at its own
// deadline and says alerts were left.
func TestAlertQueue_CloseHonoursItsDeadline(t *testing.T) {
	b := newBlockingAlerter()
	q := workspace.NewAlertQueue(b, workspace.AlertQueueOptions{Senders: 1, Logger: slog.New(slog.DiscardHandler)})
	for _, id := range []string{"r1", "r2"} {
		if err := q.AlertRunFailure(context.Background(), workspace.RunFailure{RunID: id}); err != nil {
			t.Fatal(err)
		}
	}
	<-b.started
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := q.Close(ctx)
	if err == nil || !strings.Contains(err.Error(), "1 alerts still queued") {
		t.Fatalf("Close = %v, want the deadline with 1 alert still queued", err)
	}
	close(b.release)
}

// The case that made the queue: a stranded workflow run is failed while the
// worker polls for its configs, and a receiver that hangs must not hold the
// poll (the worker gives it 30s).
func TestWorkflowService_StrandedRunAlertDoesNotHoldThePoll(t *testing.T) {
	fx := newWorkflowFixture()
	b := newBlockingAlerter()
	q := workspace.NewAlertQueue(b, workspace.AlertQueueOptions{Logger: slog.New(slog.DiscardHandler)})
	fx.svc.Alerts = q.Alerter()
	w := fx.create(t, "nightly", pipeStep(pipeAcme))
	ctx := context.Background()
	if _, err := fx.svc.TriggerWorkflow(ctx, "user-acme", w.ID); err != nil {
		t.Fatal(err)
	}
	fx.store.workflows[w.ID].Steps = nil

	start := time.Now()
	if _, err := fx.svc.GetWorkflowConfigs(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("the poll took %s with the receiver hanging", d)
	}
	<-b.started
	close(b.release)
	if err := q.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if b.count() != 1 {
		t.Fatalf("alerts sent = %d, want 1", b.count())
	}
}

type alerterFunc func(context.Context, workspace.RunFailure) error

func (f alerterFunc) AlertRunFailure(ctx context.Context, rf workspace.RunFailure) error {
	return f(ctx, rf)
}
