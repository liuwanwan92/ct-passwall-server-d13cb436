package service

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/passwall/passwall-server/internal/domain"
	"github.com/passwall/passwall-server/internal/repository/gormrepo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// ============================================================
// Part 1: Test Infrastructure
// ============================================================

// --- innerSubRepo: interface matching the real GORM repo methods ---

type innerSubRepo interface {
	ExpireActiveByOrganizationID(ctx context.Context, orgID uint, endedAt time.Time) error
	Create(ctx context.Context, sub *domain.Subscription) error
	GetByID(ctx context.Context, id uint) (*domain.Subscription, error)
	GetByOrganizationID(ctx context.Context, orgID uint) (*domain.Subscription, error)
	GetByStripeSubscriptionID(ctx context.Context, stripeSubID string) (*domain.Subscription, error)
	Update(ctx context.Context, sub *domain.Subscription) error
	ListPastDueExpired(ctx context.Context) ([]*domain.Subscription, error)
	ListCanceledExpired(ctx context.Context) ([]*domain.Subscription, error)
	ListManualExpired(ctx context.Context) ([]*domain.Subscription, error)
}

// --- recordedOp: one DB operation captured for diagnosis ---

type recordedOp struct {
	Time        time.Time
	GoroutineID uint64
	Op          string
	SubID       uint
	StateRead   string // state from a read operation
	StateWrite  string // state being written
}

// --- recordingSubRepo: wraps real GORM repo, records all ops, provides hooks ---

type recordingSubRepo struct {
	inner innerSubRepo

	mu   sync.Mutex
	ops  []recordedOp
	base time.Time

	hookMu            sync.Mutex
	onAfterGetByID    func(*domain.Subscription)
	onAfterGetByStripe func(*domain.Subscription)
	onAfterGetByOrg   func(*domain.Subscription)
	onBeforeUpdate    func(*domain.Subscription)
	onAfterUpdate     func(*domain.Subscription)
}

func newRecordingSubRepo(inner innerSubRepo) *recordingSubRepo {
	return &recordingSubRepo{inner: inner, base: time.Now()}
}

func (r *recordingSubRepo) getGoroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	var id uint64
	fmt.Sscanf(string(buf[:n]), "goroutine %d", &id)
	return id
}

func (r *recordingSubRepo) record(op recordedOp) {
	r.mu.Lock()
	r.ops = append(r.ops, op)
	r.mu.Unlock()
}

func (r *recordingSubRepo) getOps() []recordedOp {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]recordedOp, len(r.ops))
	copy(out, r.ops)
	sort.Slice(out, func(i, j int) bool { return out[i].Time.Before(out[j].Time) })
	return out
}

func (r *recordingSubRepo) resetOps() {
	r.mu.Lock()
	r.ops = r.ops[:0]
	r.base = time.Now()
	r.mu.Unlock()
}

func (r *recordingSubRepo) setHooks(
	onGetByID func(*domain.Subscription),
	onGetByStripe func(*domain.Subscription),
	onGetByOrg func(*domain.Subscription),
	onBeforeUpd func(*domain.Subscription),
	onAfterUpd func(*domain.Subscription),
) {
	r.hookMu.Lock()
	r.onAfterGetByID = onGetByID
	r.onAfterGetByStripe = onGetByStripe
	r.onAfterGetByOrg = onGetByOrg
	r.onBeforeUpdate = onBeforeUpd
	r.onAfterUpdate = onAfterUpd
	r.hookMu.Unlock()
}

// --- Interface methods with hooks ---

func (r *recordingSubRepo) GetByID(ctx context.Context, id uint) (*domain.Subscription, error) {
	sub, err := r.inner.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	r.hookMu.Lock()
	hook := r.onAfterGetByID
	r.hookMu.Unlock()
	if hook != nil {
		hook(sub)
	}
	r.record(recordedOp{
		Time: time.Now(), GoroutineID: r.getGoroutineID(),
		Op: "GetByID", SubID: id, StateRead: string(sub.State),
	})
	return sub, nil
}

func (r *recordingSubRepo) GetByOrganizationID(ctx context.Context, orgID uint) (*domain.Subscription, error) {
	sub, err := r.inner.GetByOrganizationID(ctx, orgID)
	if err != nil {
		return nil, err
	}
	r.hookMu.Lock()
	hook := r.onAfterGetByOrg
	r.hookMu.Unlock()
	if hook != nil {
		hook(sub)
	}
	r.record(recordedOp{
		Time: time.Now(), GoroutineID: r.getGoroutineID(),
		Op: "GetByOrgID", SubID: sub.ID, StateRead: string(sub.State),
	})
	return sub, nil
}

func (r *recordingSubRepo) GetByStripeSubscriptionID(ctx context.Context, stripeSubID string) (*domain.Subscription, error) {
	sub, err := r.inner.GetByStripeSubscriptionID(ctx, stripeSubID)
	if err != nil {
		return nil, err
	}
	r.hookMu.Lock()
	hook := r.onAfterGetByStripe
	r.hookMu.Unlock()
	if hook != nil {
		hook(sub)
	}
	r.record(recordedOp{
		Time: time.Now(), GoroutineID: r.getGoroutineID(),
		Op: "GetByStripeID", SubID: sub.ID, StateRead: string(sub.State),
	})
	return sub, nil
}

func (r *recordingSubRepo) Update(ctx context.Context, sub *domain.Subscription) error {
	r.hookMu.Lock()
	beforeHook := r.onBeforeUpdate
	r.hookMu.Unlock()
	if beforeHook != nil {
		beforeHook(sub)
	}

	err := r.inner.Update(ctx, sub)
	if err != nil {
		return err
	}

	r.hookMu.Lock()
	afterHook := r.onAfterUpdate
	r.hookMu.Unlock()
	if afterHook != nil {
		afterHook(sub)
	}

	r.record(recordedOp{
		Time: time.Now(), GoroutineID: r.getGoroutineID(),
		Op: "Update", SubID: sub.ID, StateWrite: string(sub.State),
	})
	return nil
}

// --- Pass-through methods ---

func (r *recordingSubRepo) ExpireActiveByOrganizationID(ctx context.Context, orgID uint, endedAt time.Time) error {
	return r.inner.ExpireActiveByOrganizationID(ctx, orgID, endedAt)
}

func (r *recordingSubRepo) Create(ctx context.Context, sub *domain.Subscription) error {
	err := r.inner.Create(ctx, sub)
	if err == nil {
		r.record(recordedOp{
			Time: time.Now(), GoroutineID: r.getGoroutineID(),
			Op: "Create", SubID: sub.ID, StateWrite: string(sub.State),
		})
	}
	return err
}

func (r *recordingSubRepo) ListPastDueExpired(ctx context.Context) ([]*domain.Subscription, error) {
	subs, err := r.inner.ListPastDueExpired(ctx)
	r.record(recordedOp{Time: time.Now(), GoroutineID: r.getGoroutineID(), Op: "ListPastDueExpired"})
	return subs, err
}

func (r *recordingSubRepo) ListCanceledExpired(ctx context.Context) ([]*domain.Subscription, error) {
	subs, err := r.inner.ListCanceledExpired(ctx)
	r.record(recordedOp{Time: time.Now(), GoroutineID: r.getGoroutineID(), Op: "ListCanceledExpired"})
	return subs, err
}

func (r *recordingSubRepo) ListManualExpired(ctx context.Context) ([]*domain.Subscription, error) {
	subs, err := r.inner.ListManualExpired(ctx)
	r.record(recordedOp{Time: time.Now(), GoroutineID: r.getGoroutineID(), Op: "ListManualExpired"})
	return subs, err
}

// --- Stub dependencies ---

type raceStubPlanRepo struct{ plan *domain.Plan }

func (r *raceStubPlanRepo) GetByCode(_ context.Context, _ string) (*domain.Plan, error) {
	return r.plan, nil
}

func (r *raceStubPlanRepo) GetByID(_ context.Context, _ uint) (*domain.Plan, error) {
	return r.plan, nil
}

type raceStubOrgRepo struct{ org *domain.Organization }

func (r *raceStubOrgRepo) GetByID(_ context.Context, _ uint) (*domain.Organization, error) {
	return r.org, nil
}

type raceNoopEmail struct{}

func (raceNoopEmail) SendPaymentFailedEmail(_ context.Context, _ *domain.Subscription) error {
	return nil
}

func (raceNoopEmail) SendSubscriptionExpiredEmail(_ context.Context, _ *domain.Subscription) error {
	return nil
}

// --- Synchronization primitives ---

// raceBarrier: ensures N goroutines all reach the barrier before any proceeds.
type raceBarrier struct {
	mu      sync.Mutex
	count   int
	target  int
	release chan struct{}
}

func newRaceBarrier(n int) *raceBarrier {
	return &raceBarrier{target: n, release: make(chan struct{})}
}

func (b *raceBarrier) arriveAndWait() {
	b.mu.Lock()
	b.count++
	if b.count >= b.target {
		close(b.release)
	}
	b.mu.Unlock()
	<-b.release
}

// stepSequencer: forces deterministic ordering between goroutines.
// Done("X") signals step X is complete; WaitFor("X") blocks until X is done.
type stepSequencer struct {
	mu    sync.Mutex
	steps map[string]chan struct{}
}

func newStepSequencer() *stepSequencer {
	return &stepSequencer{steps: make(map[string]chan struct{})}
}

func (s *stepSequencer) Done(step string) {
	s.mu.Lock()
	ch, ok := s.steps[step]
	if !ok {
		ch = make(chan struct{})
		s.steps[step] = ch
	}
	s.mu.Unlock()
	close(ch)
}

func (s *stepSequencer) WaitFor(step string) {
	s.mu.Lock()
	ch, ok := s.steps[step]
	if !ok {
		ch = make(chan struct{})
		s.steps[step] = ch
	}
	s.mu.Unlock()
	<-ch
}

// --- Test harness ---

type raceTestHarness struct {
	t        *testing.T
	db       *gorm.DB
	recorder *recordingSubRepo
	svc      SubscriptionService
	plan     *domain.Plan
	org      *domain.Organization
	cleanup  func()
}

func newRaceTestHarness(t *testing.T) *raceTestHarness {
	t.Helper()

	// Unique in-memory SQLite per harness — no shared-cache interference between iterations.
	dsn := fmt.Sprintf("file:race_%s?mode=memory&cache=shared&_busy_timeout=5000", uuid.NewString())
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{
		Logger: logger.Discard,
	})
	require.NoError(t, err)

	require.NoError(t, db.AutoMigrate(&domain.Plan{}, &domain.Organization{}, &domain.Subscription{}))

	// Seed a reusable plan + organization.
	plan := &domain.Plan{
		UUID:         uuid.New(),
		Code:         "team-monthly",
		Name:         "Team Monthly",
		BillingCycle: domain.BillingCycleMonthly,
		PriceCents:   999,
		Currency:     "USD",
		IsActive:     true,
	}
	require.NoError(t, db.Create(plan).Error)

	org := &domain.Organization{
		UUID:            uuid.New(),
		Name:            "Race Test Org",
		BillingEmail:    "test@race.org",
		EncryptedOrgKey: "test-key",
		Status:          "active",
		IsActive:        true,
	}
	require.NoError(t, db.Create(org).Error)

	innerRepo := gormrepo.NewSubscriptionRepository(db)
	recorder := newRecordingSubRepo(innerRepo)

	svc := NewSubscriptionService(
		recorder,
		&raceStubPlanRepo{plan: plan},
		&raceStubOrgRepo{org: org},
		nil, // orgService — not needed by the methods under test
		raceNoopEmail{},
		nil, // stripe — not needed (Cancel/Resume not called directly)
		&raceNoopLogger{t: t},
	)

	return &raceTestHarness{
		t:        t,
		db:       db,
		recorder: recorder,
		svc:      svc,
		plan:     plan,
		org:      org,
		cleanup:  func() { sqlDB, _ := db.DB(); sqlDB.Close() },
	}
}

// seedSub creates a subscription row with the given state and optional Stripe ID.
// graceDaysAgo > 0 sets GracePeriodEndsAt to N days in the past (expired grace).
func (h *raceTestHarness) seedSub(state domain.SubscriptionState, stripeID string, graceDaysAgo int) uint {
	h.t.Helper()
	sub := &domain.Subscription{
		UUID:           uuid.New(),
		OrganizationID: h.org.ID,
		PlanID:         h.plan.ID,
		State:          state,
	}
	if stripeID != "" {
		sub.StripeSubscriptionID = &stripeID
	}
	if graceDaysAgo > 0 {
		t := time.Now().AddDate(0, 0, -graceDaysAgo)
		sub.GracePeriodEndsAt = &t
	}
	now := time.Now()
	sub.StartedAt = &now
	renew := now.AddDate(0, 1, 0)
	sub.RenewAt = &renew
	seats := 5
	sub.SeatsPurchased = &seats

	require.NoError(h.t, h.db.Create(sub).Error)
	return sub.ID
}

// intPtr helper for *int fields.
func intPtr(v int) *int { return &v }

// getSubState reads the authoritative current state of a subscription from DB.
func (h *raceTestHarness) getSubState(id uint) domain.SubscriptionState {
	var sub domain.Subscription
	require.NoError(h.t, h.db.First(&sub, id).Error)
	return sub.State
}

// getSubFull reads the full subscription (with Plan preloaded) from DB.
func (h *raceTestHarness) getSubFull(id uint) *domain.Subscription {
	var sub domain.Subscription
	require.NoError(h.t, h.db.Preload("Plan").First(&sub, id).Error)
	return &sub
}

// dumpTimeline prints the recorded operation timeline with diagnosis.
func (h *raceTestHarness) dumpTimeline() {
	h.t.Helper()
	ops := h.recorder.getOps()
	if len(ops) == 0 {
		h.t.Log("  (no operations recorded)")
		return
	}
	base := ops[0].Time
	h.t.Logf("=== OPERATION TIMELINE (%s) ===", h.t.Name())
	for i, op := range ops {
		ms := op.Time.Sub(base).Seconds() * 1000
		line := fmt.Sprintf("  [%d] t+%06.2fms g=%-3d %-24s subID=%-3d",
			i, ms, op.GoroutineID, op.Op, op.SubID)
		if op.StateRead != "" {
			line += fmt.Sprintf("  read=%q", op.StateRead)
		}
		if op.StateWrite != "" {
			line += fmt.Sprintf("  write=%q", op.StateWrite)
		}
		h.t.Log(line)
	}
}

// detectStaleWrite returns true if a goroutine wrote data based on a stale read
// (another goroutine wrote to the same subID between this goroutine's read and write).
func (h *raceTestHarness) detectStaleWrite() bool {
	ops := h.recorder.getOps()

	type readInfo struct {
		at    time.Time
		state string
	}
	lastRead := make(map[uint64]map[uint]readInfo) // goroutine → subID → last read

	for _, op := range ops {
		g := op.GoroutineID
		sid := op.SubID

		if op.StateRead != "" {
			if lastRead[g] == nil {
				lastRead[g] = make(map[uint]readInfo)
			}
			lastRead[g][sid] = readInfo{at: op.Time, state: op.StateRead}
		}

		if op.Op == "Update" && op.StateWrite != "" && sid > 0 {
			myRead, hasRead := lastRead[g][sid]
			if !hasRead {
				continue
			}
			for _, other := range ops {
				if other.Op == "Update" &&
					other.GoroutineID != g &&
					other.SubID == sid &&
					other.Time.After(myRead.at) &&
					other.Time.Before(op.Time) {
					h.t.Logf("  STALE WRITE: g=%d wrote %q for subID=%d, "+
						"but g=%d wrote %q in between (g=%d read %q at t+%.2fms)",
						g, op.StateWrite, sid,
						other.GoroutineID, other.StateWrite,
						g, myRead.state, myRead.at.Sub(ops[0].Time).Seconds()*1000)
					return true
				}
			}
		}
	}
	return false
}

// --- Noop logger ---

type raceNoopLogger struct{ t *testing.T }

func (l *raceNoopLogger) Debug(_ string, _ ...interface{}) {}
func (l *raceNoopLogger) Info(_ string, _ ...interface{})  {}
func (l *raceNoopLogger) Infof(format string, args ...interface{}) {
	l.t.Logf(format, args...)
}
func (l *raceNoopLogger) Warn(_ string, _ ...interface{})  {}
func (l *raceNoopLogger) Error(_ string, _ ...interface{}) {}

// ============================================================
// Part 2: Race Condition Test Scenarios
// ============================================================

// -----------------------------------------------------------
// Scenario 1: Worker expires subscription that webhook just reactivated.
//
// This is the PRIMARY production bug:
//   Worker reads sub (past_due) → Webhook HandlePaymentSuccess sets active →
//   Worker ExpireSubscription re-reads → overwrites active back to expired.
//
// Root cause: ExpireSubscription does GetByID → set expired → Save().
// Save() is an unconditional UPDATE with no WHERE state=? guard.
// -----------------------------------------------------------
func TestRace_WorkerExpiresReactivatedSub(t *testing.T) {
	const iterations = 10
	reproduced := 0

	for i := 0; i < iterations; i++ {
		t.Run(fmt.Sprintf("iter_%d", i), func(t *testing.T) {
			h := newRaceTestHarness(t)
			defer h.cleanup()

			stripeID := fmt.Sprintf("stripe_race1_%d", i)
			subID := h.seedSub(domain.SubStatePastDue, stripeID, 2) // grace expired 2 days ago

			seq := newStepSequencer()
			var workerReadFired atomic.Bool

			// Hook: when ExpireSubscription calls GetByID for the first time,
			// pause the worker so the webhook can write first.
			h.recorder.setHooks(
				func(sub *domain.Subscription) { // OnAfterGetByID
					if workerReadFired.CompareAndSwap(false, true) {
						seq.Done("worker-read")
						seq.WaitFor("webhook-saved")
					}
				},
				nil, nil, nil, nil,
			)

			ctx := context.Background()
			var wg sync.WaitGroup
			var workerErr, webhookErr error
			wg.Add(2)

			// Goroutine A: Worker — ExpireSubscription does GetByID + set expired + Save
			go func() {
				defer wg.Done()
				workerErr = h.svc.ExpireSubscription(ctx, subID)
			}()

			// Goroutine B: Webhook — HandlePaymentSuccess does GetByStripeID + set active + Save
			go func() {
				defer wg.Done()
				seq.WaitFor("worker-read")
				webhookErr = h.svc.HandlePaymentSuccess(ctx, stripeID)
				seq.Done("webhook-saved")
			}()

			wg.Wait()
			require.NoError(t, workerErr)
			require.NoError(t, webhookErr)

			h.dumpTimeline()

			finalState := h.getSubState(subID)

			if finalState == domain.SubStateExpired {
				reproduced++
				t.Logf("BUG REPRODUCED: state=%s — worker's stale write overwrote webhook's active",
					finalState)
				assert.True(t, h.detectStaleWrite(),
					"diagnostic should confirm stale data overwrite")
			}
		})
	}

	t.Logf("Race reproduced in %d/%d iterations", reproduced, iterations)
	assert.Greater(t, reproduced, 0,
		"race condition should reproduce at least once — "+
			"worker ExpireSubscription clobbers webhook HandlePaymentSuccess via unconditional Save()")
}

// -----------------------------------------------------------
// Scenario 2: Concurrent webhook retries (Stripe at-least-once delivery).
//
// Two HandlePaymentSuccess calls for the same subscription race each other.
// Both read the same stale state and both write.
// While both intend state=active, the double write is non-idempotent
// and RenewAt/seats may get corrupted if interleaved with other operations.
// -----------------------------------------------------------
func TestRace_ConcurrentWebhookRetries(t *testing.T) {
	const iterations = 20
	nonIdempotent := 0

	for i := 0; i < iterations; i++ {
		t.Run(fmt.Sprintf("iter_%d", i), func(t *testing.T) {
			h := newRaceTestHarness(t)
			defer h.cleanup()

			stripeID := fmt.Sprintf("stripe_race2_%d", i)
			subID := h.seedSub(domain.SubStatePastDue, stripeID, 2)

			ctx := context.Background()
			barrier := newRaceBarrier(2)
			var wg sync.WaitGroup
			wg.Add(2)

			for g := 0; g < 2; g++ {
				go func() {
					defer wg.Done()
					barrier.arriveAndWait()
					_ = h.svc.HandlePaymentSuccess(ctx, stripeID)
				}()
			}
			wg.Wait()

			// Count how many Update calls happened for this subscription.
			updateCount := 0
			for _, op := range h.recorder.getOps() {
				if op.Op == "Update" && op.SubID == subID {
					updateCount++
				}
			}
			if updateCount > 1 {
				nonIdempotent++
			}

			finalState := h.getSubState(subID)
			assert.Equal(t, domain.SubStateActive, finalState,
				"both retries intend active; if not active, a worse interleaving happened")

			finalSub := h.getSubFull(subID)
			t.Logf("iter %d: state=%s seats=%v renewAt=%v updateCount=%d",
				i, finalState, finalSub.SeatsPurchased, finalSub.RenewAt, updateCount)
		})
	}

	t.Logf("Non-idempotent (multiple Updates) in %d/%d iterations", nonIdempotent, iterations)
	// With 2 concurrent writes, we expect >1 Update calls in most iterations.
	assert.Greater(t, nonIdempotent, 0,
		"concurrent retries should produce multiple writes — proving non-idempotency")
}

// -----------------------------------------------------------
// Scenario 3: Cancel's slow Stripe API call creates a race window.
//
// Cancel() pattern: Read sub → call Stripe API (slow) → set canceled → Save.
// During the slow API call, a webhook can modify the same subscription.
// Cancel's subsequent Save uses the stale object and clobbers webhook changes.
//
// Since Cancel() requires a real *stripe.Client (concrete type assertion),
// we simulate the Cancel read-delay-write pattern directly. This isolates
// the DB-level race without needing a Stripe API mock.
// -----------------------------------------------------------
func TestRace_CancelSlowAPI_WebhookClobber(t *testing.T) {
	const iterations = 10
	renewAtLost := 0

	for i := 0; i < iterations; i++ {
		t.Run(fmt.Sprintf("iter_%d", i), func(t *testing.T) {
			h := newRaceTestHarness(t)
			defer h.cleanup()

			stripeID := fmt.Sprintf("stripe_race3_%d", i)
			subID := h.seedSub(domain.SubStateActive, stripeID, 0)
			// renewAt is set to ~30 days from now by seedSub.
			originalRenewAt := h.getSubFull(subID).RenewAt
			require.NotNil(t, originalRenewAt)

			seq := newStepSequencer()
			var cancelReadFired atomic.Bool

			// Hook on GetByOrganizationID: fires when Cancel reads the sub.
			h.recorder.setHooks(
				nil,
				nil,
				func(sub *domain.Subscription) { // OnAfterGetByOrg
					if cancelReadFired.CompareAndSwap(false, true) {
						seq.Done("cancel-read")
						seq.WaitFor("webhook-saved")
					}
				},
				nil, nil,
			)

			ctx := context.Background()
			var wg sync.WaitGroup
			wg.Add(2)

			// Goroutine A: Simulates Cancel's core pattern —
			// Read → (Stripe API delay) → set canceled → Save
			go func() {
				defer wg.Done()
				svc := h.svc.(*subscriptionService)

				// Step 1: Read (same as Cancel's GetByOrganizationID)
				sub, err := svc.subRepo.GetByOrganizationID(ctx, h.org.ID)
				if err != nil {
					return
				}

				// Step 2: "Stripe API call" — sequencer ensures webhook runs here
				seq.WaitFor("webhook-saved")

				// Step 3: Cancel's state mutation + Save
				now := time.Now()
				sub.CancelAt = &now
				sub.State = domain.SubStateCanceled
				_ = svc.subRepo.Update(ctx, sub)
			}()

			// Goroutine B: Webhook HandlePaymentSuccess fires during the "API call"
			go func() {
				defer wg.Done()
				seq.WaitFor("cancel-read")
				_ = h.svc.HandlePaymentSuccess(ctx, stripeID)
				seq.Done("webhook-saved")
			}()

			wg.Wait()

			h.dumpTimeline()

			finalSub := h.getSubFull(subID)
			t.Logf("final: state=%s renewAt=%v", finalSub.State, finalSub.RenewAt)

			// If Cancel wrote last (state=canceled), check if the webhook's
			// RenewAt update was clobbered. The Cancel goroutine read the sub
			// BEFORE the webhook set a new RenewAt, so its Save restores the old RenewAt.
			if finalSub.State == domain.SubStateCanceled {
				if finalSub.RenewAt != nil && originalRenewAt != nil &&
					!finalSub.RenewAt.After(*originalRenewAt) {
					renewAtLost++
					t.Logf("RENEW_AT LOST: webhook set a new RenewAt, but Cancel's stale Save restored the old one")
				}
				assert.True(t, h.detectStaleWrite(),
					"diagnostic should confirm stale data overwrite from Cancel path")
			}
		})
	}

	t.Logf("RenewAt clobbered in %d/%d cancel-wins iterations", renewAtLost, iterations)
	assert.Greater(t, renewAtLost, 0,
		"Cancel's stale Save should clobber webhook's RenewAt when Cancel writes last")
}

// -----------------------------------------------------------
// Scenario 4: UpdateSeatsPurchased and HandlePaymentSuccess
// concurrently read-modify-write the same subscription row.
//
// Both call GetByStripeSubscriptionID → mutate one field → Save().
// Save() writes ALL fields from the Go struct, so the loser's
// field change is silently overwritten.
// -----------------------------------------------------------
func TestRace_SeatsUpdate_PaymentSuccess_WriteConflict(t *testing.T) {
	const iterations = 20
	seatsLost := 0
	stateLost := 0

	for i := 0; i < iterations; i++ {
		t.Run(fmt.Sprintf("iter_%d", i), func(t *testing.T) {
			h := newRaceTestHarness(t)
			defer h.cleanup()

			stripeID := fmt.Sprintf("stripe_race4_%d", i)
			subID := h.seedSub(domain.SubStatePastDue, stripeID, 2)

			ctx := context.Background()
			barrier := newRaceBarrier(2)
			var wg sync.WaitGroup
			wg.Add(2)

			go func() {
				defer wg.Done()
				barrier.arriveAndWait()
				_ = h.svc.UpdateSeatsPurchasedByStripeSubscriptionID(ctx, stripeID, intPtr(10))
			}()

			go func() {
				defer wg.Done()
				barrier.arriveAndWait()
				_ = h.svc.HandlePaymentSuccess(ctx, stripeID)
			}()

			wg.Wait()

			finalSub := h.getSubFull(subID)
			t.Logf("iter %d: state=%s seats=%v", i, finalSub.State, finalSub.SeatsPurchased)

			// Correct outcome: state=active AND seats=10
			// Lost update A: state=active but seats=5 → seats update clobbered
			if finalSub.State == domain.SubStateActive &&
				(finalSub.SeatsPurchased == nil || *finalSub.SeatsPurchased != 10) {
				seatsLost++
				t.Logf("LOST UPDATE: seats update clobbered (seats=%v, expected 10)",
					finalSub.SeatsPurchased)
			}
			// Lost update B: seats=10 but state≠active → payment update clobbered
			if finalSub.SeatsPurchased != nil && *finalSub.SeatsPurchased == 10 &&
				finalSub.State != domain.SubStateActive {
				stateLost++
				t.Logf("LOST UPDATE: payment state change clobbered (state=%s, expected active)",
					finalSub.State)
			}
		})
	}

	t.Logf("Seats lost: %d/%d, State lost: %d/%d", seatsLost, iterations, stateLost, iterations)
	totalLost := seatsLost + stateLost
	assert.Greater(t, totalLost, 0,
		"concurrent seats+payment writes should produce at least one lost update via full-row Save()")
}

// -----------------------------------------------------------
// Scenario 5: Full CheckExpiredSubscriptions batch processing
// runs concurrently with a webhook that reactivates one sub.
//
// This is the end-to-end reproduction: the actual worker code path
// (ListPastDueExpired → loop ExpireSubscription) interleaved with
// a live HandlePaymentSuccess call.
// -----------------------------------------------------------
func TestRace_FullCheckExpired_WithConcurrentReactivation(t *testing.T) {
	h := newRaceTestHarness(t)
	defer h.cleanup()

	stripeA := "stripe_full_a"
	stripeB := "stripe_full_b"
	stripeC := "stripe_full_c"

	subA := h.seedSub(domain.SubStatePastDue, stripeA, 2) // grace expired
	subB := h.seedSub(domain.SubStatePastDue, stripeB, 2) // will be reactivated by webhook
	subC := h.seedSub(domain.SubStatePastDue, stripeC, 2) // normal expiry

	seq := newStepSequencer()
	var hookFired atomic.Bool

	h.recorder.setHooks(
		func(sub *domain.Subscription) { // OnAfterGetByID
			// Fire once — when the worker starts processing the first sub.
			// This gives the webhook a window to reactivate subB.
			if hookFired.CompareAndSwap(false, true) {
				seq.Done("worker-batch-started")
				seq.WaitFor("webhook-reactivated")
			}
		},
		nil, nil, nil, nil,
	)

	ctx := context.Background()
	var wg sync.WaitGroup
	var workerErr, webhookErr error
	wg.Add(2)

	// Goroutine A: Worker runs the full CheckExpiredSubscriptions batch
	go func() {
		defer wg.Done()
		workerErr = h.svc.CheckExpiredSubscriptions(ctx)
	}()

	// Goroutine B: Webhook reactivates subB while the worker is processing
	go func() {
		defer wg.Done()
		seq.WaitFor("worker-batch-started")
		webhookErr = h.svc.HandlePaymentSuccess(ctx, stripeB)
		seq.Done("webhook-reactivated")
	}()

	wg.Wait()
	require.NoError(t, workerErr)
	require.NoError(t, webhookErr)

	h.dumpTimeline()

	stateA := h.getSubState(subA)
	stateB := h.getSubState(subB)
	stateC := h.getSubState(subC)

	t.Logf("subA=%s (expect expired)", stateA)
	t.Logf("subB=%s (expect active if webhook won, expired if worker clobbered)", stateB)
	t.Logf("subC=%s (expect expired)", stateC)

	// subA and subC should always be expired (no concurrent modification).
	assert.Equal(t, domain.SubStateExpired, stateA, "subA: normal expiry")
	assert.Equal(t, domain.SubStateExpired, stateC, "subC: normal expiry")

	// subB: webhook set it to active, but worker may have overwritten it.
	if stateB == domain.SubStateExpired {
		t.Logf("BUG REPRODUCED for subB: webhook reactivated to active, "+
			"but worker's batch ExpireSubscription clobbered it back to expired")
		assert.True(t, h.detectStaleWrite(),
			"diagnostic should confirm stale overwrite on subB")
	}

	// The test succeeds either way, but we log whether the race was reproduced.
	// Once the fix is applied (atomic UPDATE WHERE state IN ?), subB should be active.
	t.Logf("subB final verdict: %s — fix should make this 'active'", stateB)
}
