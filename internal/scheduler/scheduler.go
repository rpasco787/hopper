package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/rpasco787/hopper/internal/store"
)

// Store is the part of store.Store the scheduler needs.
type Store interface {
	TryLeadership(ctx context.Context, ttl time.Duration) (store.Leadership, error)
	DueSchedules(ctx context.Context, limit int) ([]store.CronSchedule, time.Time, error)
	AdvanceSchedule(ctx context.Context, name string, from, to time.Time) (bool, error)
	Enqueue(ctx context.Context, p store.EnqueueParams) (store.Job, bool, error)
	Now(ctx context.Context) (time.Time, error)
	UpsertSchedule(ctx context.Context, spec store.CronScheduleSpec) (store.CronSchedule, error)
	DeleteSchedulesExcept(ctx context.Context, keep []string) (int, error)
}

var _ Store = (store.Store)(nil)

// errBadSchedule marks a schedule that cannot be fired (bad expression or
// timezone, or a next occurrence that does not advance). Unlike a store error
// it never ends the term.
var errBadSchedule = errors.New("scheduler: bad schedule")

// Scheduler fires cron schedules while it holds leadership. Every broker runs
// one; at most one is active. See docs/semantics.md §13.
type Scheduler struct {
	Store Store
	// Interval paces leadership retry and, while leading, the tick. Default 5s.
	Interval time.Duration
	// LeaderTTL bounds a silent leader: how long its session may run no
	// statement before PostgreSQL frees the role (store.Store.TryLeadership).
	// Zero means DefaultLeaderTTL(Interval); it is raised to at least three
	// intervals, since a healthy leader can be idle for up to two.
	LeaderTTL time.Duration
	BatchSize int // default 100
	Logger    *slog.Logger
	// Definitions, when non-empty, are reconciled into cron_schedules each term
	// and are authoritative: other names are pruned. Empty leaves the table alone.
	Definitions []Definition
}

func (s *Scheduler) interval() time.Duration {
	if s.Interval <= 0 {
		return 5 * time.Second
	}
	return s.Interval
}

// minLeaderTTL keeps a fast test interval from making a slow statement look
// like a silent leader.
const minLeaderTTL = 3 * time.Second

// DefaultLeaderTTL is three intervals, at least three seconds.
func DefaultLeaderTTL(interval time.Duration) time.Duration {
	return max(3*interval, minLeaderTTL)
}

func (s *Scheduler) leaderTTL() time.Duration {
	if s.LeaderTTL <= 0 {
		return DefaultLeaderTTL(s.interval())
	}
	return max(s.LeaderTTL, 3*s.interval())
}

// stepTimeout bounds each store call in a term at a third of the leader TTL,
// so a cut-off leader's Check fails a step before PostgreSQL frees the role
// (argument in docs/semantics.md §13).
func (s *Scheduler) stepTimeout() time.Duration {
	return s.leaderTTL() / 3
}

func within(ctx context.Context, step time.Duration, f func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, step)
	defer cancel()
	return f(ctx)
}

func (s *Scheduler) batchSize() int {
	if s.BatchSize <= 0 {
		return 100
	}
	return s.BatchSize
}

func (s *Scheduler) logger() *slog.Logger {
	if s.Logger == nil {
		return slog.Default()
	}
	return s.Logger
}

// Run attempts a term every interval until ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context) error {
	ticker := time.NewTicker(s.interval())
	defer ticker.Stop()

	for {
		err := s.term(ctx)
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, store.ErrNotLeader):
			// Another replica leads.
		case err != nil:
			s.logger().ErrorContext(ctx, "scheduler term ended", "err", err)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// term acquires leadership, reconciles, then runs Check -> pass -> wait until
// leadership is lost, a store error occurs, or ctx ends. A reconcile failure
// ends the term before any pass fires. Every store call runs under
// stepTimeout; Release ignores ctx cancellation so a cancelled Run still
// releases.
func (s *Scheduler) term(ctx context.Context) error {
	ttl, step := s.leaderTTL(), s.stepTimeout()
	var lead store.Leadership
	if err := within(ctx, step, func(ctx context.Context) error {
		var err error
		lead, err = s.Store.TryLeadership(ctx, ttl)
		return err
	}); err != nil {
		return err
	}
	s.logger().InfoContext(ctx, "scheduler term won")
	defer func() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), step)
		defer cancel()
		if err := lead.Release(rctx); err != nil {
			s.logger().WarnContext(ctx, "scheduler release failed", "err", err)
			return
		}
		s.logger().InfoContext(ctx, "scheduler term released")
	}()

	if len(s.Definitions) > 0 {
		if err := within(ctx, step, s.reconcile); err != nil {
			return err
		}
	}

	// Dedups bad-schedule warnings; per term so a new term warns again.
	warned := map[string]string{}

	ticker := time.NewTicker(s.interval())
	defer ticker.Stop()

	for {
		if err := within(ctx, step, lead.Check); err != nil {
			return fmt.Errorf("scheduler: leadership lost: %w", err)
		}
		if err := within(ctx, step, func(ctx context.Context) error { return s.pass(ctx, warned) }); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// reconcile upserts every definition, then prunes other names (upsert first,
// so no pending tick is lost). NextRunAt comes from one read of the database
// clock, never time.Now; it only applies to new rows or changed expressions.
func (s *Scheduler) reconcile(ctx context.Context) error {
	dbNow, err := s.Store.Now(ctx)
	if err != nil {
		return fmt.Errorf("scheduler: reconcile: read database clock: %w", err)
	}
	names := make([]string, 0, len(s.Definitions))
	for _, d := range s.Definitions {
		spec, err := ParseSpec(d.Cron, d.Timezone)
		if err != nil {
			return fmt.Errorf("scheduler: reconcile %s: %w", d.Name, err)
		}
		next, err := spec.Next(dbNow)
		if err != nil {
			return fmt.Errorf("scheduler: reconcile %s: %w", d.Name, err)
		}
		// LoadFile has range-checked Priority and MaxAttempts.
		if _, err := s.Store.UpsertSchedule(ctx, store.CronScheduleSpec{
			Name: d.Name, Queue: d.Queue, CronExpr: d.Cron, Timezone: d.Timezone,
			Payload: d.Payload, Priority: int16(d.Priority), MaxAttempts: int32(d.MaxAttempts),
			Enabled: d.enabled(), NextRunAt: next,
		}); err != nil {
			return fmt.Errorf("scheduler: reconcile %s: %w", d.Name, err)
		}
		names = append(names, d.Name)
	}
	pruned, err := s.Store.DeleteSchedulesExcept(ctx, names)
	if err != nil {
		return fmt.Errorf("scheduler: reconcile: prune: %w", err)
	}
	s.logger().InfoContext(ctx, "scheduler reconciled", "schedules", len(names), "pruned", pruned)
	return nil
}

// pass fires exactly one batch of due schedules. Don't loop to drain a
// backlog: the Check before each pass bounds what a displaced leader writes.
func (s *Scheduler) pass(ctx context.Context, warned map[string]string) error {
	due, dbNow, err := s.Store.DueSchedules(ctx, s.batchSize())
	if err != nil {
		return fmt.Errorf("scheduler: due schedules: %w", err)
	}
	for _, cs := range due {
		if err := s.fire(ctx, cs, dbNow, warned); err != nil {
			if errors.Is(err, errBadSchedule) {
				continue
			}
			return err
		}
	}
	return nil
}

// fire enqueues the due tick, then advances past it. next comes from dbNow,
// not time.Now, so a lagging broker clock cannot cause a backfill. A schedule
// whose next does not advance past the tick is skipped as bad before either
// statement.
func (s *Scheduler) fire(ctx context.Context, cs store.CronSchedule, dbNow time.Time, warned map[string]string) error {
	spec, err := ParseSpec(cs.CronExpr, cs.Timezone)
	if err != nil {
		s.skipBadSchedule(ctx, cs, warned, err)
		return errBadSchedule
	}
	next, err := spec.Next(dbNow)
	if err != nil {
		s.skipBadSchedule(ctx, cs, warned, err)
		return errBadSchedule
	}
	if !next.After(cs.NextRunAt) {
		s.skipBadSchedule(ctx, cs, warned,
			fmt.Errorf("next occurrence %s does not advance past fired tick %s", next, cs.NextRunAt))
		return errBadSchedule
	}

	key := IdempotencyKey(cs.Name, cs.NextRunAt)
	job, inserted, err := s.Store.Enqueue(ctx, store.EnqueueParams{
		Queue:          cs.Queue,
		Payload:        cs.Payload,
		Priority:       cs.Priority,
		RunAt:          cs.NextRunAt,
		MaxAttempts:    cs.MaxAttempts,
		IdempotencyKey: &key,
	})
	if err != nil {
		return fmt.Errorf("scheduler: enqueue %s: %w", cs.Name, err)
	}
	s.logger().InfoContext(ctx, "scheduler tick fired",
		"schedule", cs.Name, "tick", cs.NextRunAt, "job_id", job.ID, "deduplicated", !inserted)

	ok, err := s.Store.AdvanceSchedule(ctx, cs.Name, cs.NextRunAt, next)
	if err != nil {
		return fmt.Errorf("scheduler: advance %s: %w", cs.Name, err)
	}
	if !ok {
		// Another leader already advanced past this tick; not an error.
		s.logger().WarnContext(ctx, "scheduler stale advance", "schedule", cs.Name, "tick", cs.NextRunAt)
	}
	return nil
}

// skipBadSchedule warns once per (name, cron_expr, timezone) per term.
func (s *Scheduler) skipBadSchedule(ctx context.Context, cs store.CronSchedule, warned map[string]string, cause error) {
	sig := cs.CronExpr + "|" + cs.Timezone
	if warned[cs.Name] == sig {
		return
	}
	warned[cs.Name] = sig
	s.logger().WarnContext(ctx, "scheduler skipped bad schedule",
		"schedule", cs.Name, "cron_expr", cs.CronExpr, "timezone", cs.Timezone, "err", cause)
}
