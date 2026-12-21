package worker

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// The errors a caller can branch on. The lease-related ones are also handler
// context cancellation causes: check context.Cause with errors.Is.
var (
	// ErrNoHandlers is returned by Run when nothing was registered.
	ErrNoHandlers = errors.New("worker: no handlers registered")

	// ErrLeaseLost means the broker refused a call under this delivery's lease
	// token: the job was reaped or someone else holds it.
	ErrLeaseLost = errors.New("worker: lease lost")

	// ErrLeaseExpired means the SDK's own conservative lease deadline passed,
	// concluded locally without asking the broker.
	ErrLeaseExpired = errors.New("worker: lease expired")

	// ErrJobCancelled means a client cancelled the job while it was running.
	ErrJobCancelled = errors.New("worker: job cancelled")

	// ErrShuttingDown cancels handler contexts at the forced-shutdown deadline.
	ErrShuttingDown = errors.New("worker: shutting down")

	// ErrAbandoned is returned by Run when the shutdown deadline passed with
	// work in flight. Those jobs are redelivered after their leases expire.
	ErrAbandoned = errors.New("worker: shutdown deadline reached with work in flight")
)

// abandonedError carries what was still in flight at the deadline; it unwraps
// to ErrAbandoned.
type abandonedError struct {
	deliveries, handlers, acquiring, confirming int
}

func (e *abandonedError) Error() string {
	return fmt.Sprintf(
		"worker: shutdown deadline reached with %d active deliveries (%d running handlers, %d acquiring a lease, %d awaiting confirmation)",
		e.deliveries, e.handlers, e.acquiring, e.confirming)
}

func (e *abandonedError) Unwrap() error { return ErrAbandoned }

// maxErrorBytes bounds a Nack message, suffix included.
const maxErrorBytes = 4096

const truncationSuffix = "… (truncated)"

// sanitizeError makes a handler's error storable: Postgres text rejects NUL
// bytes and invalid UTF-8, which would fail the Nack rather than the job.
func sanitizeError(s string) string {
	s = strings.ReplaceAll(s, "\x00", "")
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "�")
	}
	if len(s) <= maxErrorBytes {
		return s
	}
	// Cut back to a rune start so the result never ends in half a character.
	keep := maxErrorBytes - len(truncationSuffix)
	for keep > 0 && !utf8.RuneStart(s[keep]) {
		keep--
	}
	return s[:keep] + truncationSuffix
}
