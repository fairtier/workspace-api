package workspace

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/fairtier/workspace-api/core"
)

// ErrNotificationNotFound is returned when a notification does not exist or is
// not owned by the caller's tenant.
var ErrNotificationNotFound = errors.New("notification not found")

// Notification is a single in-app notification (the top-bar bell). It is
// tenant-scoped: CustomerSlug identifies the workspace the event belongs to.
type Notification struct {
	ID           string
	CustomerSlug string
	Type         string // "pipeline_run" | "provisioning" | "snapshot" | "info"
	Title        string
	Body         string
	Link         string // optional Console route name to deep-link to
	// Audience is who sees it; empty is AudienceMembers.
	Audience  NotificationAudience
	Read      bool
	CreatedAt time.Time
}

// NotificationAudience is who in the workspace a notification is for. The
// read state is the workspace's, not a person's: one administrator marking an
// administrators' notification read marks it read for all of them.
type NotificationAudience string

const (
	// AudienceMembers: every member, and every client acting for one (an
	// access token, an MCP agent). The default.
	AudienceMembers NotificationAudience = "members"
	// AudienceAdmins: workspace administrators signed in as themselves
	// (LookupRole says RoleAdmin). A call made with an access token or
	// through MCP never sees one, whoever owns the token: a token has no
	// role (README § "Workspace administrators"), so what only an
	// administrator may read stays out of its reach. While the directory
	// cannot be asked, an administrator sees only the members' ones.
	AudienceAdmins NotificationAudience = "admins"
)

// orDefault is a as stored: empty is AudienceMembers.
func (a NotificationAudience) orDefault() NotificationAudience {
	if a == "" {
		return AudienceMembers
	}
	return a
}

// NotificationView is what one caller sees of the workspace's notifications:
// the audiences it belongs to. The zero value sees the members' ones only.
type NotificationView struct {
	Admins bool
}

// Audiences lists the audiences v sees, the shape the repository filters by.
func (v NotificationView) Audiences() []NotificationAudience {
	if v.Admins {
		return []NotificationAudience{AudienceMembers, AudienceAdmins}
	}
	return []NotificationAudience{AudienceMembers}
}

// Sees reports whether v sees n.
func (v NotificationView) Sees(n *Notification) bool {
	return n.Audience.orDefault() == AudienceMembers || v.Admins
}

// NotificationRepository persists notifications.
type NotificationRepository interface {
	// CreateNotification inserts n, populating n.ID and n.CreatedAt.
	CreateNotification(ctx context.Context, n *Notification) error
	// CreateNotificationOnce inserts n under the id the caller set in n.ID,
	// populating n.CreatedAt, unless a notification with that id exists;
	// created reports whether this call inserted it.
	CreateNotificationOnce(ctx context.Context, n *Notification) (created bool, err error)
	// ListNotifications returns the tenant's notifications for the given
	// audiences, newest first, capped at limit.
	ListNotifications(ctx context.Context, customerSlug string, audiences []NotificationAudience, limit int) ([]Notification, error)
	// UnreadCount returns the number of the tenant's unread notifications
	// for the given audiences.
	UnreadCount(ctx context.Context, customerSlug string, audiences []NotificationAudience) (int, error)
	// MarkRead marks one notification read, scoped to the tenant and the
	// audiences; returns ErrNotificationNotFound if none of them has it.
	MarkRead(ctx context.Context, customerSlug string, audiences []NotificationAudience, id string) error
	// MarkAllRead marks all of the tenant's notifications for the given
	// audiences read.
	MarkAllRead(ctx context.Context, customerSlug string, audiences []NotificationAudience) error
}

// Notifier is the producer-side interface used by other services (e.g. pipeline
// run reporting) to raise a notification without depending on the full service.
type Notifier interface {
	Notify(ctx context.Context, n Notification) error
}

// NotificationPublisher fans a persisted notification out to every replica for
// live delivery. The in-process broker only reaches subscribers connected to
// the same replica; the publisher (Postgres LISTEN/NOTIFY) bridges the gap so a
// run reported on one replica is streamed to a browser connected to another.
// Each replica — including the one that raised the notification — receives the
// broadcast back through its own listener, so delivery stays exactly-once per
// replica.
type NotificationPublisher interface {
	PublishNotification(ctx context.Context, n Notification) error
}

// NotificationBroker is an in-process pub/sub for live notification delivery to
// streaming subscribers. It is per-replica: a notification raised on one replica
// is streamed to subscribers connected to that replica. The persisted list (via
// the repository) is the cross-replica source of truth; the broker only powers
// the live push on top of it.
type NotificationBroker struct {
	mu   sync.Mutex
	subs map[string]map[*subscriber]struct{} // keyed by customer_slug
}

type subscriber struct {
	ch   chan Notification
	view NotificationView
}

// NewNotificationBroker returns an empty broker.
func NewNotificationBroker() *NotificationBroker {
	return &NotificationBroker{subs: make(map[string]map[*subscriber]struct{})}
}

// Subscribe registers a live subscriber for a tenant that sees what view
// sees. The returned channel receives notifications until the returned cancel
// func is called. Sends are non-blocking: a slow consumer drops messages
// rather than stalling producers (the persisted list backfills anything missed
// on reconnect).
func (b *NotificationBroker) Subscribe(customerSlug string, view NotificationView) (<-chan Notification, func()) {
	s := &subscriber{ch: make(chan Notification, 16), view: view}
	b.mu.Lock()
	if b.subs[customerSlug] == nil {
		b.subs[customerSlug] = make(map[*subscriber]struct{})
	}
	b.subs[customerSlug][s] = struct{}{}
	b.mu.Unlock()

	cancel := func() {
		b.mu.Lock()
		if set := b.subs[customerSlug]; set != nil {
			if _, ok := set[s]; ok {
				delete(set, s)
				close(s.ch)
			}
			if len(set) == 0 {
				delete(b.subs, customerSlug)
			}
		}
		b.mu.Unlock()
	}
	return s.ch, cancel
}

// Broadcast delivers n to every live subscriber of its tenant whose view
// sees it (non-blocking).
// Called both by the local Notify fallback and by the cross-replica listener
// when a NOTIFY payload arrives from Postgres.
func (b *NotificationBroker) Broadcast(n Notification) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for s := range b.subs[n.CustomerSlug] {
		if !s.view.Sees(&n) {
			continue
		}
		select {
		case s.ch <- n:
		default: // drop for slow consumers; list view backfills
		}
	}
}

// NotificationService orchestrates notification CRUD + live delivery.
type NotificationService struct {
	Workspaces    Resolver
	Notifications NotificationRepository
	Broker        *NotificationBroker
	// Publisher bridges live delivery across replicas (Postgres LISTEN/NOTIFY).
	// When set, Notify hands off to it and the local broker is fed by this
	// replica's listener; when nil (tests, single-replica), Notify falls back
	// to delivering straight into the local broker.
	Publisher NotificationPublisher
	// Members is the workspace's member directory (LookupRole): who sees
	// the administrators' notifications. Nil: nobody does.
	Members MemberDirectory
	Logger  *slog.Logger
}

// NotificationCaller is who asks for notifications: the subject the call
// acts as, and whether it is that person's own sign-in. An access token's
// call, or an MCP call, is not (SignIn false), whoever owns the token.
type NotificationCaller struct {
	ID     core.UserID
	SignIn bool
}

// View is what c sees: the administrators' notifications too exactly when c
// is a person signed in as themselves whom the directory calls an
// administrator. A token principal, a member, a non-member and a directory
// that cannot be asked all see the members' notifications only.
func (s *NotificationService) View(ctx context.Context, c NotificationCaller) NotificationView {
	if !s.mayBeAdmin(c) {
		return NotificationView{}
	}
	role, _, _ := LookupRole(ctx, s.Members, s.Logger, c.ID)
	return NotificationView{Admins: role == RoleAdmin}
}

// defaultListLimit caps the bell's history load.
const defaultListLimit = 50

// mayBeAdmin reports whether c could be an administrator at all: a person's
// own sign-in, with a directory to ask.
func (s *NotificationService) mayBeAdmin(c NotificationCaller) bool {
	return c.SignIn && !c.ID.IsTokenPrincipal() && s.Members != nil
}

// List returns the caller's tenant's recent notifications that the caller
// sees, newest first.
func (s *NotificationService) List(ctx context.Context, c NotificationCaller) ([]Notification, error) {
	slug, view, err := s.resolve(ctx, c)
	if err != nil {
		return nil, err
	}
	return s.Notifications.ListNotifications(ctx, slug, view.Audiences(), defaultListLimit)
}

// UnreadCount returns how many of the notifications the caller sees are
// unread.
func (s *NotificationService) UnreadCount(ctx context.Context, c NotificationCaller) (int, error) {
	slug, view, err := s.resolve(ctx, c)
	if err != nil {
		return 0, err
	}
	return s.Notifications.UnreadCount(ctx, slug, view.Audiences())
}

// MarkRead marks one of the notifications the caller sees read; one it does
// not see is ErrNotificationNotFound.
func (s *NotificationService) MarkRead(ctx context.Context, c NotificationCaller, id string) error {
	slug, view, err := s.resolve(ctx, c)
	if err != nil {
		return err
	}
	return s.Notifications.MarkRead(ctx, slug, view.Audiences(), id)
}

// MarkAllRead marks all of the notifications the caller sees read, and no
// others.
func (s *NotificationService) MarkAllRead(ctx context.Context, c NotificationCaller) error {
	slug, view, err := s.resolve(ctx, c)
	if err != nil {
		return err
	}
	return s.Notifications.MarkAllRead(ctx, slug, view.Audiences())
}

// resolve finds the caller's tenant and what the caller sees of it.
func (s *NotificationService) resolve(ctx context.Context, c NotificationCaller) (string, NotificationView, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, c.ID)
	if err != nil {
		return "", NotificationView{}, fmt.Errorf("get workspace: %w", err)
	}
	return ws.Slug, s.View(ctx, c), nil
}

// Subscribe resolves the caller to a tenant and returns a live channel of the
// tenant's notifications the caller sees, plus a cancel func. Used by the
// streaming RPC. The channel is already filtered: a caller who can never be
// an administrator (a token, an MCP call, no directory) is subscribed to the
// members' notifications only, and for a person's own sign-in each
// administrators' notification is passed through Visible before it is put on
// the channel, so the stream follows the directory's current answer (a
// stream opened during an outage, or before a promotion or a demotion) and
// no consumer can skip the check.
func (s *NotificationService) Subscribe(ctx context.Context, c NotificationCaller) (<-chan Notification, func(), error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, c.ID)
	if err != nil {
		return nil, nil, fmt.Errorf("get workspace: %w", err)
	}
	if s.Broker == nil {
		return nil, nil, fmt.Errorf("broker not configured")
	}
	if !s.mayBeAdmin(c) {
		ch, cancel := s.Broker.Subscribe(ws.Slug, NotificationView{})
		return ch, countedUnsubscribe(ctx, cancel), nil
	}
	raw, cancel := s.Broker.Subscribe(ws.Slug, NotificationView{Admins: true})
	out := make(chan Notification, cap(raw))
	// The broker closes raw on cancel, which ends this and closes out.
	go func() {
		defer close(out)
		for n := range raw {
			if !s.Visible(ctx, c, &n) {
				continue
			}
			select {
			case out <- n:
			default: // a slow consumer drops it, as the broker does
			}
		}
	}()
	return out, countedUnsubscribe(ctx, cancel), nil
}

// Visible reports whether c sees n now, asked again for an administrators'
// notification (the directory caches its answer briefly), so a long-lived
// stream follows promotions, demotions and the end of an outage.
func (s *NotificationService) Visible(ctx context.Context, c NotificationCaller, n *Notification) bool {
	if n.Audience.orDefault() == AudienceMembers {
		return true
	}
	return s.View(ctx, c).Sees(n)
}

// countedUnsubscribe tracks the live stream count around the broker's cancel.
// The broker's own cancel is idempotent, so the decrement is guarded by a Once
// rather than trusting each caller to unsubscribe exactly once — a double call
// would otherwise drive the gauge negative and keep it there for the process's
// lifetime.
//
// The count is taken here rather than inside the broker because this is where
// a subscriber means "a Console has this workspace open": the broker is also
// fed by the cross-replica listener, which subscribes nothing.
func countedUnsubscribe(ctx context.Context, cancel func()) func() {
	notificationSubscribers.Add(ctx, 1)
	var once sync.Once
	return func() {
		once.Do(func() {
			// Detached: the stream's own context is already cancelled by the
			// time this runs, and a cancelled context drops the measurement.
			notificationSubscribers.Add(context.WithoutCancel(ctx), -1)
			cancel()
		})
	}
}

// Notify persists n and pushes it to live subscribers. It implements Notifier
// so producers (e.g. pipeline run reporting) can raise notifications.
//
// Persistence populates n.ID and n.CreatedAt before the live push, so the
// broadcast frame carries the same identity the list view will show. When a
// cross-replica Publisher is configured it owns delivery — the NOTIFY loops
// back through every replica's listener, this one included — and a publish
// failure degrades to a local-only broadcast so at least same-replica
// subscribers still see it. The persisted list backfills anything missed.
func (s *NotificationService) Notify(ctx context.Context, n Notification) error {
	if n.Type == "" {
		n.Type = "info"
	}
	n.Audience = n.Audience.orDefault()
	if err := s.Notifications.CreateNotification(ctx, &n); err != nil {
		return fmt.Errorf("create notification: %w", err)
	}
	return s.deliver(ctx, n)
}

// NotifyOnce is Notify for a notification whose id the caller chose (n.ID,
// a UUID): it is persisted and pushed only if no notification with that id
// exists yet, so a producer that may run again (a periodic check, a second
// replica) raises it exactly once. raised reports whether this call did.
func (s *NotificationService) NotifyOnce(ctx context.Context, n Notification) (bool, error) {
	if n.ID == "" {
		return false, errors.New("notify once: no notification id")
	}
	if n.Type == "" {
		n.Type = "info"
	}
	n.Audience = n.Audience.orDefault()
	created, err := s.Notifications.CreateNotificationOnce(ctx, &n)
	if err != nil {
		return false, fmt.Errorf("create notification: %w", err)
	}
	if !created {
		return false, nil
	}
	return true, s.deliver(ctx, n)
}

// deliver counts a persisted notification and pushes it live.
func (s *NotificationService) deliver(ctx context.Context, n Notification) error {
	// Counted on persistence, not on delivery: the row is what the bell shows,
	// and the live push is a best-effort optimisation on top of it.
	notificationsPublished.Add(ctx, 1, metric.WithAttributes(attrNotificationTyp.String(n.Type)))
	if s.Publisher != nil {
		if err := s.Publisher.PublishNotification(ctx, n); err != nil {
			if s.Broker != nil {
				s.Broker.Broadcast(n)
			}
			return fmt.Errorf("publish notification: %w", err)
		}
		return nil
	}
	if s.Broker != nil {
		s.Broker.Broadcast(n)
	}
	return nil
}
