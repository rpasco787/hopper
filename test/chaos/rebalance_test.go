//go:build chaos

package chaos

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const agedOut = "lease stream reached its maximum age"

// scaleWorkers runs n workers and waits until each has opened a stream.
func (s *stack) scaleWorkers(n int) {
	s.t.Helper()
	s.compose(upLimit, "up", "-d", "--no-build", "--no-recreate", "--wait",
		"--scale", fmt.Sprintf("worker=%d", n), "worker")
	for _, w := range s.containers("worker") {
		s.eventually(func() bool { return s.logged(w, "lease stream opened") > 0 },
			time.Minute, 200*time.Millisecond, "%s never opened a lease stream", w)
	}
}

// openStreams is broker c's open lease streams since its current process
// started, from its log (metrics ports aren't published here).
func (s *stack) openStreams(c string) int {
	es, _ := s.entries(c)
	start := 0
	for i, e := range es {
		if e.Msg == "broker listening" {
			start = i
		}
	}
	n := 0
	for _, e := range es[start:] {
		switch e.Msg {
		case "lease stream opened":
			n++
		case "lease stream closed":
			n--
		}
	}
	return n
}

// loggedBetween counts c's msg lines logged in [from, to).
func (s *stack) loggedBetween(c, msg string, from, to time.Time) int {
	es, _ := s.entries(c)
	n := 0
	for _, e := range es {
		if e.Msg == msg && !e.Time.Before(from) && e.Time.Before(to) {
			n++
		}
	}
	return n
}

// TestLeaseStreamAgeOutsStrandNothing is the control run with streams and
// connections aging out every ~5s: every job must still complete on its first
// lease. Extras is checked too, since ExecutionProblems allows a stranded
// leased-but-unsent row (NeverReceived).
func TestLeaseStreamAgeOutsStrandNothing(t *testing.T) {
	const (
		age  = 5 * time.Second
		jobs = 6000
	)
	s := up(t, "ageouts", "HOPPER_CHAOS_WORKER_BROKER=brokers:9090", "HOPPER_CHAOS_STREAM_AGE="+age.String())
	brokers := []string{s.containers("broker")[0], s.containers("broker-standby")[0]}

	from := time.Now()
	run := s.enqueue("ageouts", jobs, 100)
	s.waitFinished(run, jobs, 5*time.Minute)
	to := time.Now()

	rep := s.reconcile(run)
	t.Logf("run %s: %s", run, summary(rep))
	require.Empty(t, rep.ExecutionProblems())
	require.Empty(t, rep.AttemptProblems())
	require.Empty(t, rep.Extras, "an age-out stranded a lease, or something else redelivered a job")
	aged := 0
	for _, b := range brokers {
		aged += s.loggedBetween(b, agedOut, from, to)
	}
	t.Logf("  %d lease streams aged out while jobs ran", aged)
	require.GreaterOrEqual(t, aged, 10, "too few age-outs during the run to say anything about them")
}

// TestStreamsSpreadBackAfterABrokerReturns: with one broker stopped the
// survivor serves all streams; after it returns, streams move back only as the
// survivor's streams and connections age out (~20s) and round robin re-places
// them. Placement is random, so it waits for each broker to hold half an even
// share and reports the time rather than bounding it.
//
// A drain may leave rows leased but unsent (§11), so only ExecutionProblems
// is checked here.
func TestStreamsSpreadBackAfterABrokerReturns(t *testing.T) {
	const (
		workers = 8
		age     = 20 * time.Second
		jobs    = 40000
	)
	s := up(t, "rebalance", "HOPPER_CHAOS_WORKER_BROKER=brokers:9090", "HOPPER_CHAOS_STREAM_AGE="+age.String())
	s.scaleWorkers(workers)
	returning, survivor := s.containers("broker")[0], s.containers("broker-standby")[0]

	run := s.enqueue("rebalance", jobs, 100)
	s.waitCompleted(run, jobs/20, 2*time.Minute)

	s.stop(returning)
	s.eventually(func() bool { return s.openStreams(survivor) == workers },
		time.Minute, time.Second, "the survivor never served every stream")

	s.start(returning)
	back := time.Now()
	fair := workers / 4 // half of an even share across two brokers
	s.eventually(func() bool {
		a, b := s.openStreams(returning), s.openStreams(survivor)
		return a+b == workers && a >= fair && b >= fair
	}, 5*time.Minute, time.Second, "streams never spread back to the returned broker")
	settled := time.Now()
	t.Logf("streams per broker %d/%d, %s after the broker came back (stream and connection age %s)",
		s.openStreams(returning), s.openStreams(survivor), settled.Sub(back).Round(time.Second), age)
	require.Positive(t, s.loggedBetween(survivor, agedOut, back, settled),
		"streams reached the returned broker without any of the survivor's ageing out")

	s.waitFinished(run, jobs, 8*time.Minute)
	rep := s.reconcile(run)
	t.Logf("run %s: %s", run, summary(rep))
	require.Empty(t, rep.ExecutionProblems(), "no job lost and no handler started twice")
}
