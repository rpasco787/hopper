// Package accounting reconciles worker logs with database rows to check that
// a run executed every job exactly once (docs/semantics.md §11, §15).
package accounting

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/google/uuid"
)

// Log messages from worker/ and cmd/worker. A renamed message makes the run
// fail (jobs look never started), never pass.
const (
	msgWorkerStarting  = "worker starting"
	msgJobStarted      = "job started"
	msgHandlerFinished = "handler finished"
	msgJobConfirmed    = "job confirmed"
	msgUnstartedNack   = "nacking an unstarted job"
	msgShutdownStarted = "shutdown started"
	msgDeadlineReached = "shutdown deadline reached"
	msgWorkerStopped   = "worker stopped"
)

// lossMessages are the worker's records of giving up a lease; each carries the
// lease_id. A renamed message leaves a repeat unexplained, so the run fails.
var lossMessages = map[string]bool{
	"lease expired locally; cancelling the handler":                      true,
	"heartbeat rejected; cancelling the handler":                         true,
	"lease expired while applying a renewal; cancelling the handler":     true,
	"job confirmation refused; someone else may have it now":             true,
	"job left unconfirmed; its lease ran out and it will be redelivered": true,
	"job left unconfirmed; the worker was shutting down":                 true,
	"handler returned after the shutdown deadline; not confirming":       true,
}

// Row is one job as the database left it.
type Row struct {
	ID       uuid.UUID
	State    string // jobs.state
	Attempts int
	// LeaseID is the last lease granted (for a completed job, the one that
	// completed it). uuid.Nil if never leased or not loaded; AttemptProblems needs it.
	LeaseID uuid.UUID
	// LastError is jobs.last_error; empty when null.
	LastError string
}

// Line holds the fields of a worker's JSON log line that accounting reads.
type Line struct {
	// Time orders events across pods, which assumes they share a clock (true
	// for one Docker VM or one kind node).
	Time            time.Time `json:"time"`
	Msg             string    `json:"msg"`
	JobID           string    `json:"job_id"`
	LeaseID         string    `json:"lease_id"`
	Operation       string    `json:"operation"` // "ack" or "nack", on "job confirmed"
	RunningHandlers *int      `json:"running_handlers"`

	// Read by the conformance judges (contract.go, concurrency.go, judge.go).
	Level            string `json:"level"`
	WorkerID         string `json:"worker_id"`
	Queue            string `json:"queue"`
	Attempt          *int   `json:"attempt"`
	Concurrency      *int   `json:"concurrency"`       // on "worker starting"
	ActiveDeliveries *int   `json:"active_deliveries"` // on the shutdown lines
	Acquiring        *int   `json:"acquiring"`         // on "shutdown deadline reached"
	Confirming       *int   `json:"confirming"`        // on "shutdown deadline reached"
}

// Log is one worker pod's or container's captured output.
type Log struct {
	Pod   string
	Lines []Line
	// Unparsed counts non-blank, non-JSON lines; cmd/worker writes those only
	// when it exits with an error.
	Unparsed int
}

// Parse reads one process's output.
func Parse(pod string, r io.Reader) (Log, error) {
	return ParseFiltered(pod, r, nil)
}

// ParseFiltered is Parse keeping only lines about jobs keep accepts, plus
// lines about no job. Each run of dropped lines becomes one empty line with
// the run's last time, since Reconcile still needs process last-line times
// (CauseKilled); so Reconcile on the kept rows matches Parse. A nil keep keeps all.
func ParseFiltered(pod string, r io.Reader, keep func(jobID string) bool) (Log, error) {
	l := Log{Pod: pod}
	dropping := false
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		b := bytes.TrimSpace(sc.Bytes())
		if len(b) == 0 {
			continue
		}
		var line Line
		if err := json.Unmarshal(b, &line); err != nil || line.Msg == "" {
			l.Unparsed++
			continue
		}
		if keep != nil && line.JobID != "" && !keep(line.JobID) {
			if !dropping {
				l.Lines = append(l.Lines, Line{})
				dropping = true
			}
			if !line.Time.IsZero() {
				l.Lines[len(l.Lines)-1].Time = line.Time
			}
			continue
		}
		dropping = false
		l.Lines = append(l.Lines, line)
	}
	return l, sc.Err()
}

// Shutdown is what one process logged about its own graceful shutdown.
type Shutdown struct {
	Pod             string
	RunningHandlers int  // handlers running when the drain began
	Stopped         bool // logged "worker stopped": the drain finished inside its budget
	DeadlineReached bool
}

// Extra is a completed job with lost leases. Each of its Attempts-1 earlier
// leases was nacked unstarted, restarted a handler, or never reached the
// worker (reaped, unlogged). Only restarts are duplicate executions (§11.5).
type Extra struct {
	ID             uuid.UUID
	Attempts       int
	UnstartedNacks int
	// Restarted counts handler starts beyond the first.
	Restarted int
	// NeverReceived is Attempts-1-UnstartedNacks-Restarted, inferred not
	// measured. Below zero, the log and the row disagree.
	NeverReceived int
}

// Process is one worker process in a pod's log; each "worker starting" line
// begins one (a pod restarted in place logs several). Lines before the first
// belong to process 0, started before the capture.
type Process struct {
	Pod    string
	N      int
	Starts int // handler starts it logged for the run's jobs
	// Interrupted counts starts never logged finishing.
	Interrupted int
	Stopped     bool // logged "worker stopped"
	// Cut: ended without a clean stop and another process followed in the pod
	// (killed or crashed).
	Cut bool
	// Last is when it logged its last line; a cut process died after Last.
	Last time.Time
}

// Repeat is a handler start under a lease that did not complete its job.
// Cause is empty when nothing in the run explains it.
type Repeat struct {
	ID      uuid.UUID
	LeaseID string
	Pod     string
	Process int // Process.N
	Cause   string
	// StartedAt is this lease's start; NextStartedAt the job's next start
	// under any lease. Zero when the log has no times.
	StartedAt, NextStartedAt time.Time
}

// Causes of a Repeat.
const (
	CauseNacked = "nacked" // its handler failed and the worker nacked it: an ordinary retry
	CauseLost   = "lost"   // the worker logged giving the lease up (lossMessages)
	// CauseKilled: its process was cut, and the job started again only after
	// that process's last line, so the kill came first.
	CauseKilled = "killed"
	// CauseAcked: acked, yet ran again; only a lost commit explains it, so
	// AttemptProblems still reports it.
	CauseAcked = "acked"
)

// Report is the reconciliation of one run.
type Report struct {
	Jobs, Completed int
	Duplicated      map[uuid.UUID]int // run jobs whose handler started more than once
	NeverStarted    []uuid.UUID       // completed with no captured start
	Unfinished      []Row
	Extras          []Extra
	// Sums over Extras.
	ExtraLeases, UnstartedNacks, Restarted, NeverReceived int
	Shutdowns                                             []Shutdown
	Unparsed                                              map[string]int // pod -> non-JSON lines
	Processes                                             []Process
	Repeats                                               []Repeat

	// leaseProblems are reported by AttemptProblems.
	leaseProblems []string
}

type leaseKey struct {
	job   uuid.UUID
	lease string
}

type leaseSeen struct {
	starts                        int
	process                       int       // index into Report.Processes of its first start
	startedAt                     time.Time // of its first start
	finished, acked, nacked, lost bool
}

// Reconcile matches the run's rows against every pod's log, ignoring lines
// about jobs not in rows.
func Reconcile(rows []Row, logs []Log) Report {
	inRun := make(map[uuid.UUID]bool, len(rows))
	for _, r := range rows {
		inRun[r.ID] = true
	}
	starts, nacks := map[uuid.UUID]int{}, map[uuid.UUID]int{}
	leases := map[leaseKey]*leaseSeen{}
	jobLeases := map[uuid.UUID][]string{} // started leases per job, in log order
	rep := Report{Jobs: len(rows), Duplicated: map[uuid.UUID]int{}, Unparsed: map[string]int{}}
	for _, l := range logs {
		if l.Unparsed > 0 {
			rep.Unparsed[l.Pod] = l.Unparsed
		}
		var sd *Shutdown
		first, proc := len(rep.Processes), -1
		current := func() int {
			if proc < 0 {
				rep.Processes = append(rep.Processes, Process{Pod: l.Pod})
				proc = len(rep.Processes) - 1
			}
			return proc
		}
		for _, line := range l.Lines {
			if line.Msg != msgWorkerStarting && proc >= 0 && !line.Time.IsZero() {
				rep.Processes[proc].Last = line.Time
			}
			if line.Msg == msgWorkerStarting {
				n := 1
				if proc >= 0 {
					n = rep.Processes[proc].N + 1
				}
				rep.Processes = append(rep.Processes, Process{Pod: l.Pod, N: n, Last: line.Time})
				proc = len(rep.Processes) - 1
				continue
			}
			id, err := uuid.Parse(line.JobID)
			ours := err == nil && inRun[id]
			key := leaseKey{id, line.LeaseID}
			switch {
			case line.Msg == msgJobStarted && ours:
				process := current()
				if !line.Time.IsZero() {
					rep.Processes[process].Last = line.Time
				}
				starts[id]++
				ls := leases[key]
				if ls == nil {
					ls = &leaseSeen{process: process, startedAt: line.Time}
					leases[key] = ls
					jobLeases[id] = append(jobLeases[id], line.LeaseID)
				}
				ls.starts++
				rep.Processes[process].Starts++
			case line.Msg == msgUnstartedNack && ours:
				nacks[id]++
			case line.Msg == msgHandlerFinished && ours && leases[key] != nil:
				leases[key].finished = true
			case line.Msg == msgJobConfirmed && ours && leases[key] != nil:
				switch line.Operation {
				case "ack":
					leases[key].acked = true
				case "nack":
					leases[key].nacked = true
				}
			case lossMessages[line.Msg] && ours && leases[key] != nil:
				leases[key].lost = true
			case line.Msg == msgShutdownStarted:
				sd = &Shutdown{Pod: l.Pod}
				if line.RunningHandlers != nil {
					sd.RunningHandlers = *line.RunningHandlers
				}
			case line.Msg == msgDeadlineReached:
				if sd != nil {
					sd.DeadlineReached = true
				}
			case line.Msg == msgWorkerStopped:
				rep.Processes[current()].Stopped = true
				if sd != nil {
					sd.Stopped = true
				}
			}
		}
		if sd != nil {
			rep.Shutdowns = append(rep.Shutdowns, *sd)
		}
		for i := first; i < len(rep.Processes)-1; i++ {
			rep.Processes[i].Cut = !rep.Processes[i].Stopped
		}
	}
	for _, ls := range leases {
		if !ls.finished {
			rep.Processes[ls.process].Interrupted++
		}
	}
	for _, r := range rows {
		n := starts[r.ID]
		if n > 1 {
			rep.Duplicated[r.ID] = n
		}
		if r.State != "completed" {
			rep.Unfinished = append(rep.Unfinished, r)
			continue
		}
		rep.Completed++
		if n == 0 {
			rep.NeverStarted = append(rep.NeverStarted, r.ID)
		}
		if lost := r.Attempts - 1; lost > 0 || nacks[r.ID] > 0 {
			e := Extra{ID: r.ID, Attempts: r.Attempts, UnstartedNacks: nacks[r.ID], Restarted: max(n-1, 0)}
			e.NeverReceived = lost - e.UnstartedNacks - e.Restarted
			rep.Extras = append(rep.Extras, e)
			rep.ExtraLeases += lost
			rep.UnstartedNacks += e.UnstartedNacks
			rep.Restarted += e.Restarted
			rep.NeverReceived += e.NeverReceived
		}
		rep.judgeLeases(r, jobLeases[r.ID], leases)
	}
	return rep
}

func (rep *Report) judgeLeases(r Row, started []string, leases map[leaseKey]*leaseSeen) {
	if r.LeaseID == uuid.Nil {
		rep.leaseProblems = append(rep.leaseProblems,
			fmt.Sprintf("job %s: completed with no lease_id; load the rows with it to judge attempts", r.ID))
		return
	}
	final := r.LeaseID.String()
	if len(started) > r.Attempts {
		rep.leaseProblems = append(rep.leaseProblems, fmt.Sprintf(
			"job %s: %d leases started a handler but the row counts %d attempts", r.ID, len(started), r.Attempts))
	}
	if len(started) > 0 && leases[leaseKey{r.ID, final}] == nil {
		rep.leaseProblems = append(rep.leaseProblems, fmt.Sprintf(
			"job %s: completed under lease %s, which no captured process started", r.ID, final))
	}
	for _, lease := range started {
		ls := leases[leaseKey{r.ID, lease}]
		if ls.starts > 1 {
			rep.leaseProblems = append(rep.leaseProblems,
				fmt.Sprintf("job %s: lease %s started %d handlers", r.ID, lease, ls.starts))
		}
		if lease == final {
			continue
		}
		p := rep.Processes[ls.process]
		rp := Repeat{ID: r.ID, LeaseID: lease, Pod: p.Pod, Process: p.N,
			StartedAt: ls.startedAt, NextStartedAt: nextStart(r.ID, ls.startedAt, started, leases)}
		switch {
		case ls.acked:
			rp.Cause = CauseAcked
			rep.leaseProblems = append(rep.leaseProblems, fmt.Sprintf(
				"job %s: lease %s was acked, yet the job ran again and completed under lease %s", r.ID, lease, final))
		case ls.nacked:
			rp.Cause = CauseNacked
		case ls.lost:
			rp.Cause = CauseLost
		case p.Cut && (rp.StartedAt.IsZero() || rp.NextStartedAt.IsZero()):
			rep.leaseProblems = append(rep.leaseProblems, fmt.Sprintf(
				"job %s: lease %s ran on %s process %d, which was cut, but the log has no times to show the job started again only after the cut",
				r.ID, lease, p.Pod, p.N))
		case p.Cut && !rp.NextStartedAt.After(p.Last):
			rep.leaseProblems = append(rep.leaseProblems, fmt.Sprintf(
				"job %s: lease %s ran on %s process %d, but the job started again at %s, before that process's last line at %s; the kill came later and cannot explain it",
				r.ID, lease, p.Pod, p.N, rp.NextStartedAt.Format(time.RFC3339Nano), p.Last.Format(time.RFC3339Nano)))
		case p.Cut:
			rp.Cause = CauseKilled
		default:
			rep.leaseProblems = append(rep.leaseProblems, fmt.Sprintf(
				"job %s: lease %s started on %s process %d, and no kill, nack or record of losing it explains the job running again",
				r.ID, lease, p.Pod, p.N))
		}
		rep.Repeats = append(rep.Repeats, rp)
	}
}

func nextStart(id uuid.UUID, after time.Time, started []string, leases map[leaseKey]*leaseSeen) time.Time {
	var next time.Time
	if after.IsZero() {
		return next
	}
	for _, lease := range started {
		at := leases[leaseKey{id, lease}].startedAt
		if at.After(after) && (next.IsZero() || at.Before(next)) {
			next = at
		}
	}
	return next
}

// Problems lists every reason the run fails to show each job executing
// exactly once under graceful shutdown. Empty means the claim holds.
func (r Report) Problems() []string {
	p := r.ExecutionProblems()
	if !r.shutDownMidHandler() {
		p = append(p, "no worker was shut down while a handler ran; the run says nothing about graceful shutdown")
		slices.Sort(p)
	}
	return p
}

// ExecutionProblems is Problems without requiring a shutdown mid-handler, for
// runs whose shutdowns may all find workers idle (e.g. autoscaler scale-down).
func (r Report) ExecutionProblems() []string {
	p := r.commonProblems()
	for id, n := range r.Duplicated {
		p = append(p, fmt.Sprintf("job %s: handler started %d times", id, n))
	}
	slices.Sort(p)
	return p
}

// AttemptProblems judges a run where processes may be SIGKILLed: repeat starts
// are allowed if each lease starts at most one handler, attempts cover every
// started lease, no acked lease is followed by another, and each non-final
// start is explained by a nack, a logged lease loss or an earlier kill.
// Rows need LeaseID and logs need times.
func (r Report) AttemptProblems() []string {
	p := append(r.commonProblems(), r.leaseProblems...)
	slices.Sort(p)
	return p
}

func (r Report) commonProblems() []string {
	var p []string
	for _, id := range r.NeverStarted {
		p = append(p, fmt.Sprintf("job %s: completed, but no worker logged its start; the log capture is incomplete", id))
	}
	for _, row := range r.Unfinished {
		p = append(p, fmt.Sprintf("job %s: ended %s after %d attempts", row.ID, row.State, row.Attempts))
	}
	for _, e := range r.Extras {
		if e.NeverReceived < 0 {
			p = append(p, fmt.Sprintf("job %s: %d unstarted nacks and %d restarted handlers logged but only %d leases before the one that completed it; the log and the row disagree",
				e.ID, e.UnstartedNacks, e.Restarted, e.Attempts-1))
		}
	}
	for pod, n := range r.Unparsed {
		p = append(p, fmt.Sprintf("pod %s: %d non-JSON lines; cmd/worker prints those only when it exits with an error", pod, n))
	}
	for _, s := range r.Shutdowns {
		if s.DeadlineReached {
			p = append(p, fmt.Sprintf("pod %s: shutdown deadline reached; work was abandoned", s.Pod))
		}
		if !s.Stopped {
			p = append(p, fmt.Sprintf("pod %s: shutdown started but the worker never logged a clean stop", s.Pod))
		}
	}
	return p
}

func (r Report) shutDownMidHandler() bool {
	for _, s := range r.Shutdowns {
		if s.RunningHandlers > 0 {
			return true
		}
	}
	return false
}
