package postgres

// cron_schedules deliberately has only its primary key: at tens of rows a
// seq scan is cheaper than index writes. Revisit at thousands of schedules.

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/rpasco787/hopper/internal/store"
)

const cronColumns = `name, queue, payload, cron_expr, timezone, enabled,
	priority, max_attempts, next_run_at, last_enqueued_at, created_at, updated_at`

// UpsertSchedule inserts or updates one schedule and returns the stored row.
// The pending tick is kept unless cron_expr or timezone changed.
func (s *Store) UpsertSchedule(ctx context.Context, spec store.CronScheduleSpec) (store.CronSchedule, error) {
	payload := spec.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	maxAttempts := spec.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = defaultMaxAttempts
	}

	rows, err := s.pool.Query(ctx, `
		insert into cron_schedules
		    (name, queue, payload, cron_expr, timezone, enabled, priority, max_attempts, next_run_at)
		values ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		on conflict (name) do update set
		    queue        = excluded.queue,
		    payload      = excluded.payload,
		    cron_expr    = excluded.cron_expr,
		    timezone     = excluded.timezone,
		    enabled      = excluded.enabled,
		    priority     = excluded.priority,
		    max_attempts = excluded.max_attempts,
		    next_run_at  = case
		        when cron_schedules.cron_expr is distinct from excluded.cron_expr
		          or cron_schedules.timezone  is distinct from excluded.timezone
		        then excluded.next_run_at
		        else cron_schedules.next_run_at
		    end,
		    updated_at = now()
		returning `+cronColumns,
		spec.Name, spec.Queue, payload, spec.CronExpr, spec.Timezone, spec.Enabled,
		spec.Priority, maxAttempts, spec.NextRunAt,
	)
	if err != nil {
		return store.CronSchedule{}, wrap("upsert schedule", err)
	}
	cs, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[store.CronSchedule])
	if err != nil {
		return store.CronSchedule{}, wrap("upsert schedule", err)
	}
	return cs, nil
}

// dueRow embeds store.CronSchedule so RowToStructByName scans it and db_now together.
type dueRow struct {
	store.CronSchedule
	DBNow time.Time `db:"db_now"`
}

// DueSchedules returns up to limit enabled, due schedules soonest first,
// and the database clock that judged them (docs/semantics.md §13). No FOR
// UPDATE: leadership, not row locks, excludes other replicas.
func (s *Store) DueSchedules(ctx context.Context, limit int) ([]store.CronSchedule, time.Time, error) {
	rows, err := s.pool.Query(ctx, `
		select `+cronColumns+`, now() as db_now
		from cron_schedules
		where enabled and next_run_at <= now()
		order by next_run_at
		limit $1`,
		limit)
	if err != nil {
		return nil, time.Time{}, wrap("due schedules", err)
	}
	due, err := pgx.CollectRows(rows, pgx.RowToStructByName[dueRow])
	if err != nil {
		return nil, time.Time{}, wrap("due schedules", err)
	}
	if len(due) == 0 {
		return nil, time.Time{}, nil
	}

	out := make([]store.CronSchedule, len(due))
	dbNow := due[0].DBNow
	for i, d := range due {
		out[i] = d.CronSchedule
	}
	return out, dbNow, nil
}

// AdvanceSchedule moves a schedule's tick from from to to if next_run_at still
// equals from. false (no match) is a normal failover outcome, not an error.
func (s *Store) AdvanceSchedule(ctx context.Context, name string, from, to time.Time) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		update cron_schedules
		set next_run_at = $3, last_enqueued_at = now(), updated_at = now()
		where name = $1 and next_run_at = $2`,
		name, from, to)
	if err != nil {
		return false, wrap("advance schedule", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ListSchedules returns every schedule ordered by name. Inspection only.
func (s *Store) ListSchedules(ctx context.Context) ([]store.CronSchedule, error) {
	rows, err := s.pool.Query(ctx, `select `+cronColumns+` from cron_schedules order by name`)
	if err != nil {
		return nil, wrap("list schedules", err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowToStructByName[store.CronSchedule])
	if err != nil {
		return nil, wrap("list schedules", err)
	}
	return got, nil
}

// Now returns the database's current time, the clock new schedules' first
// ticks are computed from, so a skewed broker clock can't pick them.
func (s *Store) Now(ctx context.Context) (time.Time, error) {
	var now time.Time
	if err := s.pool.QueryRow(ctx, `select now()`).Scan(&now); err != nil {
		return time.Time{}, wrap("now", err)
	}
	return now, nil
}

// DeleteSchedulesExcept deletes every schedule whose name is not in keep and
// returns how many it removed. An empty keep is rejected so a missing file
// can't wipe every schedule.
func (s *Store) DeleteSchedulesExcept(ctx context.Context, keep []string) (int, error) {
	if len(keep) == 0 {
		return 0, errors.New("store: delete schedules except: keep is required")
	}
	tag, err := s.pool.Exec(ctx, `delete from cron_schedules where not (name = any($1))`, keep)
	if err != nil {
		return 0, wrap("delete schedules except", err)
	}
	return int(tag.RowsAffected()), nil
}
