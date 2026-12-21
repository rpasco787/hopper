package store

import "time"

// Observer is told about committed job transitions.
// Each is reported at most once, only after a
// confirmed commit, so counts can undercount but never overcount.

// Calls are synchronous and concurrent. Implementations must not block, call
// back into the Store, or retain the slice passed to Leased.
type Observer interface {
	// Enqueued: Enqueue inserted a row. A deduplicated Enqueue is not reported.
	Enqueued(queue string)
	// Leased: Lease granted these deliveries; Attempts == 1 is a first delivery.
	Leased(jobs []Job)
	// Completed: Ack completed a job. Instants are the database's; leasedAt may be zero.
	Completed(queue string, leasedAt, finishedAt time.Time)
	// Nacked: Nack applied the retry policy; dead means it was dead-lettered.
	Nacked(queue string, dead bool)
	// LeaseExpired: the reaper took back an expired lease; dead as for Nacked.
	LeaseExpired(queue string, dead bool)
}

// NopObserver observes nothing.
type NopObserver struct{}

func (NopObserver) Enqueued(string)                        {}
func (NopObserver) Leased([]Job)                           {}
func (NopObserver) Completed(string, time.Time, time.Time) {}
func (NopObserver) Nacked(string, bool)                    {}
func (NopObserver) LeaseExpired(string, bool)              {}
