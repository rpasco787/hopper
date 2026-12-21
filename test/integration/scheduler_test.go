package integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/rpasco787/hopper/internal/scheduler"
	"github.com/rpasco787/hopper/internal/store"
	"github.com/rpasco787/hopper/internal/store/postgres"
)

// schedulerLockKey mirrors internal/store/postgres/leadership.go.
const schedulerLockKey int64 = 7_243_015_119_421_078

// leaderQuery names the session holding the scheduler lock.
const leaderQuery = `
	select a.application_name, l.pid
	from pg_locks l join pg_stat_activity a on a.pid = l.pid
	where l.locktype = 'advisory' and l.granted
	  and (l.classid::bigint << 32) | l.objid::bigint = $1`

type lockHolder struct {
	Name string `db:"application_name"`
	PID  int32  `db:"pid"`
}

// lockHolders returns every session holding the scheduler lock. It returns
// errors, not require, because Eventually conditions run off the test goroutine.
func lockHolders(ctx context.Context) ([]lockHolder, error) {
	rows, err := pool.Query(ctx, leaderQuery, schedulerLockKey)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByName[lockHolder])
}

// heldBy reports whether exactly one session, named in names, holds the lock.
func heldBy(ctx context.Context, names []string) bool {
	holders, err := lockHolders(ctx)
	return err == nil && len(holders) == 1 && slices.Contains(names, holders[0].Name)
}

// requireLeader returns the single holder of the scheduler lock.
func requireLeader(t *testing.T, ctx context.Context) lockHolder {
	t.Helper()
	holders, err := lockHolders(ctx)
	require.NoError(t, err)
	require.Len(t, holders, 1, "exactly one session must hold the scheduler lock")
	return holders[0]
}

// identifiedPool tags every session with name as application_name. MaxConns 4:
// one connection holds the leadership term, the rest serve its queries.
func identifiedPool(t *testing.T, name string) *pgxpool.Pool {
	t.Helper()
	cfg := pool.Config().Copy()
	cfg.ConnConfig.RuntimeParams["application_name"] = name
	cfg.MaxConns = 4
	p, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	return p
}

type schedulerRun struct {
	name   string
	cancel context.CancelFunc
	done   chan error
}

// schedulerInterval is the test schedulers' retry and tick period.
const schedulerInterval = 50 * time.Millisecond

func startScheduler(name string, st store.Store) *schedulerRun {
	ctx, cancel := context.WithCancel(context.Background())
	r := &schedulerRun{name: name, cancel: cancel, done: make(chan error, 1)}
	s := &scheduler.Scheduler{
		Store:    st,
		Interval: schedulerInterval,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	go func() { r.done <- s.Run(ctx) }()
	return r
}

// stop cancels and joins the scheduler; Run must return context.Canceled.
func (r *schedulerRun) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	select {
	case err := <-r.done:
		require.ErrorIs(t, err, context.Canceled, "scheduler %s", r.name)
	case <-time.After(10 * time.Second):
		t.Fatalf("scheduler %s did not stop", r.name)
	}
}

// failoverBudget bounds how long an ungraceful death may leave the role vacant.
// Locally the pending tick fires 0.4-1.0s after the kill; 3s leaves CI headroom.
const failoverBudget = 3 * time.Second

// electionAllowance is the slack on top of one interval for a takeover. It
// tolerates -race but still fails a takeover that waited a second interval.
const electionAllowance = 150 * time.Millisecond

// awaitTakeover waits until one of survivors holds the lock and returns it with
// the latency since since (an overestimate, so bounds on it are conservative).
func awaitTakeover(t *testing.T, ctx context.Context, survivors []string, since time.Time) (string, time.Duration) {
	t.Helper()
	deadline := time.Now().Add(2 * failoverBudget)
	for time.Now().Before(deadline) {
		holders, err := lockHolders(ctx)
		if err == nil && len(holders) == 1 && slices.Contains(survivors, holders[0].Name) {
			return holders[0].Name, time.Since(since)
		}
		time.Sleep(2 * time.Millisecond)
	}
	holders, err := lockHolders(ctx)
	t.Fatalf("no survivor of %v took the lock within %s of the kill (holders %v, err %v)",
		survivors, 2*failoverBudget, holders, err)
	return "", 0
}

func requireTakeoverWithinOneInterval(t *testing.T, latency, interval time.Duration) {
	t.Helper()
	require.LessOrEqual(t, latency, interval+electionAllowance,
		"takeover took %s; one interval is %s plus %s for the winning election", latency, interval, electionAllowance)
}

// TestSchedulerFailover: twenty times, the leader's session is killed and
// another scheduler takes over and fires the pending tick, no occurrence twice.
// Row counts prove nothing: the idempotency index blocks duplicates.
func TestSchedulerFailover(t *testing.T) {
	names := []string{"hopper-sched-0", "hopper-sched-1", "hopper-sched-2"}
	stores := map[string]store.Store{}
	for _, name := range names {
		stores[name] = postgres.New(identifiedPool(t, name))
	}
	for i := range 20 {
		t.Run(fmt.Sprintf("round-%02d", i), func(t *testing.T) {
			failoverRound(t, names, stores)
		})
	}
}

func failoverRound(t *testing.T, names []string, stores map[string]store.Store) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, err := pool.Exec(ctx, "truncate jobs, cron_schedules")
	require.NoError(t, err)

	// Seed in the past on a whole second, where @every 1s ticks land, so the
	// first tick is due at once.
	var seed time.Time
	require.NoError(t, pool.QueryRow(ctx, "select date_trunc('second', now())").Scan(&seed))
	_, err = postgres.New(pool).UpsertSchedule(ctx, store.CronScheduleSpec{
		Name: "failover", Queue: "cron_demo", CronExpr: "@every 1s", Timezone: "UTC",
		Enabled: true, NextRunAt: seed,
	})
	require.NoError(t, err)

	runs := map[string]*schedulerRun{}
	for _, name := range names {
		runs[name] = startScheduler(name, stores[name])
	}
	stopped := map[string]bool{}
	defer func() {
		for name, r := range runs {
			if !stopped[name] {
				r.stop(t)
			}
		}
	}()

	require.Eventually(t, func() bool { return jobAt(ctx, seed) },
		5*time.Second, 10*time.Millisecond, "a leader must be elected and fire the seeded tick")

	holder := requireLeader(t, ctx)
	leader, pid := holder.Name, holder.PID
	require.Contains(t, names, leader)

	var pending time.Time
	require.NoError(t, pool.QueryRow(ctx,
		"select next_run_at from cron_schedules where name = 'failover'").Scan(&pending))

	// Kill the session before cancelling the leader, so the survivors win an
	// election caused by a crash, not a Release.
	_, err = pool.Exec(ctx, "select pg_terminate_backend($1)", pid)
	require.NoError(t, err)
	killedAt := time.Now()
	runs[leader].stop(t)
	stopped[leader] = true

	survivors := slices.DeleteFunc(slices.Clone(names), func(n string) bool { return n == leader })
	successor, latency := awaitTakeover(t, ctx, survivors, killedAt)
	requireTakeoverWithinOneInterval(t, latency, schedulerInterval)
	// Wait for the advance, not just the job: the job row lands one statement
	// earlier, and stopping between the two would leave the fire unfinished.
	require.Eventually(t, func() bool {
		return heldBy(ctx, survivors) && jobAt(ctx, pending) && nextRunAt(ctx).After(pending)
	}, 2*failoverBudget, 10*time.Millisecond,
		"a survivor must take the lock, fire the tick pending at the crash (%s) and advance past it", pending)
	t.Logf("killed %s; %s took over in %s and fired tick %s %s after the kill", leader, successor,
		latency.Round(time.Millisecond), pending.Format(time.TimeOnly), time.Since(killedAt).Round(time.Millisecond))

	for _, name := range survivors {
		runs[name].stop(t)
		stopped[name] = true
	}

	assertScheduleIntegrity(t, ctx, "cron_demo", "failover", seed, pending)
}

// nextRunAt reads the pending tick, or zero on error (safe inside Eventually).
func nextRunAt(ctx context.Context) time.Time {
	var next time.Time
	if err := pool.QueryRow(ctx,
		"select next_run_at from cron_schedules where name = 'failover'").Scan(&next); err != nil {
		return time.Time{}
	}
	return next
}

func jobAt(ctx context.Context, runAt time.Time) bool {
	var found bool
	err := pool.QueryRow(ctx,
		"select exists (select 1 from jobs where queue = 'cron_demo' and run_at = $1)", runAt).Scan(&found)
	return err == nil && found
}

// assertScheduleIntegrity checks a failover fired every pending tick, none twice,
// with no gap over the budget. Smaller gaps are allowed: catch-up skips missed
// occurrences (docs/semantics.md §13).
func assertScheduleIntegrity(t *testing.T, ctx context.Context, queue, schedule string, seed time.Time, pending ...time.Time) {
	t.Helper()
	assertScheduleIntegrityWithin(t, ctx, queue, schedule, failoverBudget, seed, pending...)
}

// assertScheduleIntegrityWithin is assertScheduleIntegrity with a given gap budget.
func assertScheduleIntegrityWithin(t *testing.T, ctx context.Context, queue, schedule string, budget time.Duration, seed time.Time, pending ...time.Time) {
	t.Helper()
	rows, err := pool.Query(ctx, "select run_at from jobs where queue = $1 order by run_at, id", queue)
	require.NoError(t, err)
	runAts, err := pgx.CollectRows(rows, pgx.RowTo[time.Time])
	require.NoError(t, err)
	require.NotEmpty(t, runAts)

	onLattice := func(ts time.Time) bool {
		return ts.UnixMicro()%1_000_000 == 0 && !ts.Before(seed) && ts.Sub(seed)%time.Second == 0
	}

	require.True(t, runAts[0].Equal(seed), "the seeded tick fires first: got %s, seeded %s", runAts[0], seed)
	for i, ts := range runAts {
		require.True(t, onLattice(ts), "job %d run_at %s is off the one-second lattice from %s", i, ts, seed)
		if i == 0 {
			continue
		}
		gap := ts.Sub(runAts[i-1])
		// Strictly increasing also proves count(*) == count(distinct run_at).
		require.Positive(t, gap, "occurrence %s fired twice", ts)
		require.LessOrEqual(t, gap, budget, "gap before %s exceeds the failover budget", ts)
		if gap > time.Second {
			t.Logf("gap of %s before %s (catch-up skipped %d occurrence(s))", gap, ts.Format(time.TimeOnly), int(gap/time.Second)-1)
		}
	}
	for _, p := range pending {
		require.Truef(t, slices.ContainsFunc(runAts, p.Equal), "the tick pending at the crash (%s) was lost", p)
	}

	var next time.Time
	require.NoError(t, pool.QueryRow(ctx,
		"select next_run_at from cron_schedules where name = $1", schedule).Scan(&next))
	// Equal is allowed: a stop can land between a tick's enqueue and advance,
	// and the next leader re-fires into the idempotency key. Behind would be a
	// rewound schedule.
	last := runAts[len(runAts)-1]
	require.False(t, next.Before(last), "next_run_at %s must not trail the last job %s", next, last)
	if next.Equal(last) {
		t.Logf("stopped inside the fire/advance window: %s enqueued, not yet advanced", last.Format(time.TimeOnly))
	}
	require.True(t, onLattice(next), "next_run_at %s is off the lattice", next)
}
