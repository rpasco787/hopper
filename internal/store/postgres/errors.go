package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/rpasco787/hopper/internal/store"
)

// wrap names the failed operation and marks unreachable-database errors with
// store.ErrUnavailable (and ErrNotSent). Every database error must go through
// here (TestEveryStoreErrorGoesThroughWrap).
func wrap(op string, err error) error {
	switch {
	case notSent(err):
		return fmt.Errorf("store: %s: %w: %w: %w", op, store.ErrUnavailable, store.ErrNotSent, err)
	case unavailable(err):
		return fmt.Errorf("store: %s: %w: %w", op, store.ErrUnavailable, err)
	}
	return fmt.Errorf("store: %s: %w", op, err)
}

// notSent reports whether err certainly preceded sending anything; it implies
// unavailable. Caller cancellation is never marked, even if nothing was sent.
func notSent(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errNoConnection) {
		return true
	}
	var connect *pgconn.ConnectError
	if errors.As(err, &connect) {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return pgconn.SafeToRetry(err) && unavailable(err)
}

// unavailable reports whether err means the database was unreachable or dropped
// the connection. 25006 (read-only) covers a standby mid-failover. Caller
// cancellation and deadlines are not unavailability.
func unavailable(err error) bool {
	if err == nil {
		return false
	}
	// Before the cancellation check: this error also wraps DeadlineExceeded.
	if errors.Is(err, errNoConnection) {
		return true
	}
	var connect *pgconn.ConnectError
	if errors.As(err, &connect) {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "57P01", "57P02", "57P03", "53300", "25006":
			return true
		}
		return len(pgErr.Code) == 5 && pgErr.Code[:2] == "08"
	}
	var netErr net.Error
	return errors.As(err, &netErr) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, pgconn.ErrConnClosed)
}
