package worker

import "time"

// freshFraction: a delivery received less than grant/freshFraction after its
// matched credit was sent starts without an ownership check, leaving at least
// 0.8 of the grant so renewals at G/3 and 2G/3 fit
// (docs/design/credit-anchored-freshness.md, docs/semantics.md §11.3).
const freshFraction = 10

// freshDeadline is the start rule; times are local monotonic. The broker
// leases only against credit it has received, so creditSent + grant is a safe
// deadline; age only decides whether enough lease remains to skip the check.
func freshDeadline(creditSent, received time.Time, grant time.Duration) (time.Time, bool) {
	if creditSent.IsZero() || grant <= 0 {
		return time.Time{}, false
	}
	age := received.Sub(creditSent)
	if age < 0 || age >= grant/freshFraction {
		return time.Time{}, false
	}
	return deadlineFrom(creditSent, grant), true
}
