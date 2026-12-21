package worker

import "time"

// Observer receives handler lifecycle events, for metrics. It runs
// synchronously on the delivery's goroutine: it must be concurrency-safe, fast
// and must not panic (the SDK does not recover it). Time spent in
// HandlerFinished delays the Ack or Nack and uses up lease time.
type Observer interface {
	// HandlerStarted is called when a handler starts; never for a delivery
	// nacked unstarted.
	HandlerStarted(queue string)
	// HandlerFinished is called when the handler returns, with its status and
	// wall time.
	HandlerFinished(queue string, status HandlerStatus, d time.Duration)
}

// HandlerStatus describes how a handler returned.
type HandlerStatus string

const (
	HandlerOK    HandlerStatus = "ok"
	HandlerError HandlerStatus = "error"
	HandlerPanic HandlerStatus = "panic"
)

type nopObserver struct{}

func (nopObserver) HandlerStarted(string) {}

func (nopObserver) HandlerFinished(string, HandlerStatus, time.Duration) {}
