package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
)

// confirmRPCTimeout bounds one Ack or Nack attempt.
const confirmRPCTimeout = 5 * time.Second

// confirmation is how reporting an outcome ended. Refused means someone else
// may hold the job; unconfirmed means it likely ran and will be redelivered.
type confirmation int

const (
	confirmed confirmation = iota
	confirmationRefused
	confirmationUnconfirmed
	confirmationAbandoned
)

func (c confirmation) String() string {
	switch c {
	case confirmed:
		return "confirmed"
	case confirmationRefused:
		return "refused"
	case confirmationUnconfirmed:
		return "unconfirmed"
	default:
		return "abandoned"
	}
}

// confirmer reports one delivery's outcome via Ack or Nack.
type confirmer struct {
	rpc      hopperv1.HopperServiceClient
	log      *slog.Logger
	forceCtx context.Context
	lease    *lease
	jobID    uuid.UUID
	leaseID  uuid.UUID
}

func (c *confirmer) ack() (confirmation, error) {
	// The request is built once so every retry presents identical identifiers.
	req := &hopperv1.AckRequest{Id: c.jobID.String(), LeaseId: c.leaseID.String()}
	return c.confirm("ack", func(ctx context.Context) error {
		_, err := c.rpc.Ack(ctx, req)
		return err
	})
}

func (c *confirmer) nack(message string) (confirmation, error) {
	req := &hopperv1.NackRequest{
		Id:      c.jobID.String(),
		LeaseId: c.leaseID.String(),
		Error:   sanitizeError(message),
	}
	return c.confirm("nack", func(ctx context.Context) error {
		_, err := c.rpc.Nack(ctx, req)
		return err
	})
}

// confirm retries one confirmation until the lease or forced-shutdown deadline.
//
// A re-Ack is safe because completed rows keep lease_id; a re-Nack while the
// row is scheduled or dead. Once the promoter makes it available, a retry can
// get ABORTED with the same token: "no longer actionable", not "re-leased".
func (c *confirmer) confirm(op string, call func(context.Context) error) (confirmation, error) {
	b := newBackoff()
	for attempt := 1; ; attempt++ {
		deadline, cause := c.lease.state()
		if cause != nil {
			return confirmationUnconfirmed, cause
		}
		if err := c.forceCtx.Err(); err != nil {
			return confirmationAbandoned, context.Cause(c.forceCtx)
		}
		now := time.Now()
		if !now.Before(deadline) {
			return confirmationUnconfirmed, ErrLeaseExpired
		}

		ctx, cancel := context.WithDeadline(c.forceCtx, earlier(now.Add(confirmRPCTimeout), deadline))
		err := call(ctx)
		cancel()
		if err == nil {
			return confirmed, nil
		}
		if c.forceCtx.Err() != nil {
			return confirmationAbandoned, context.Cause(c.forceCtx)
		}
		if !retryableConfirmation(err) {
			return confirmationRefused, err
		}
		c.log.Debug("retrying a confirmation", "operation", op, "attempt", attempt, "err", err)

		delay := min(b.next(), time.Until(deadline))
		if delay <= 0 {
			return confirmationUnconfirmed, ErrLeaseExpired
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-c.forceCtx.Done():
			timer.Stop()
			return confirmationAbandoned, context.Cause(c.forceCtx)
		}
	}
}

// retryableConfirmation retries only network failures. Not INTERNAL: a
// Postgres error may be a permanent rejection or an ambiguous commit.
func retryableConfirmation(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	default:
		return false
	}
}

// logConfirmation logs "job confirmed" only once the broker accepted the call.
func logConfirmation(log *slog.Logger, op string, outcome confirmation, err error) {
	switch outcome {
	case confirmed:
		log.Info("job confirmed", "operation", op, "outcome", outcome.String())
	case confirmationRefused:
		log.Warn("job confirmation refused; someone else may have it now",
			"operation", op, "outcome", outcome.String(), "err", err)
	case confirmationUnconfirmed:
		log.Warn("job left unconfirmed; its lease ran out and it will be redelivered",
			"operation", op, "outcome", outcome.String(), "err", err)
	default:
		log.Warn("job left unconfirmed; the worker was shutting down",
			"operation", op, "outcome", outcome.String(), "err", err)
	}
}
