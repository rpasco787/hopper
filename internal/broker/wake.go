package broker

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/rpasco787/hopper/internal/store"
)

// Wakeups are hints: a failure costs an idle stream one poll interval, so
// nothing here blocks an RPC.
const (
	announceTimeout = 2 * time.Second
	listenRetryMin  = 100 * time.Millisecond
	listenRetryMax  = 5 * time.Second
)

// wakeups tells idle lease streams a queue may have work (docs/semantics.md §9).
//
// One enqueue wakes one parked stream. A wake no parked stream can take moves
// a generation that streams check before parking, so it is not lost. Queues no
// local stream took are announced to other brokers, coalesced per call.
type wakeups struct {
	mu      sync.Mutex
	streams map[chan<- struct{}]*wakeStream
	gen     uint64              // moves when a wake found no parked stream to take it
	pending map[string]struct{} // queues not yet announced to other brokers
	kick    chan struct{}       // buffered 1: pending is non-empty
}

type wakeStream struct {
	queues []string
	parked bool // waiting for work after an empty lease
}

func newWakeups() *wakeups {
	return &wakeups{
		streams: make(map[chan<- struct{}]*wakeStream),
		pending: make(map[string]struct{}),
		kick:    make(chan struct{}, 1),
	}
}

// subscribe registers ch for queues and returns its unsubscribe func.
func (w *wakeups) subscribe(ch chan<- struct{}, queues []string) func() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.streams[ch] = &wakeStream{queues: queues}
	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		delete(w.streams, ch)
	}
}

// generation is read just before leasing and passed to park.
func (w *wakeups) generation() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.gen
}

// park marks ch's stream as waiting after a lease begun at gen. It returns
// false if an unserved wake happened since, so the stream must lease again.
func (w *wakeups) park(ch chan<- struct{}, gen uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if gen != w.gen {
		return false
	}
	if st, ok := w.streams[ch]; ok {
		st.parked = true
	}
	return true
}

// unpark records that the stream's wait is over.
func (w *wakeups) unpark(ch chan<- struct{}) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if st, ok := w.streams[ch]; ok {
		st.parked = false
	}
}

// wake signals and unparks one parked stream serving queue, reporting whether
// one took it; otherwise it moves the generation. The empty queue wakes every
// stream; the listener sends it on (re)connect, as missed announcements are lost.
func (w *wakeups) wake(queue string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if queue == "" {
		w.gen++
		for ch := range w.streams {
			signal(ch)
		}
		return len(w.streams) > 0
	}
	for ch, st := range w.streams {
		if st.parked && slices.Contains(st.queues, queue) {
			st.parked = false
			signal(ch)
			return true
		}
	}
	w.gen++
	return false
}

func signal(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default: // already signalled; the stream has not looked yet
	}
}

// announce wakes a local stream for queue, or else schedules it for other brokers.
func (w *wakeups) announce(queue string) {
	if w.wake(queue) {
		return
	}
	w.mu.Lock()
	w.pending[queue] = struct{}{}
	w.mu.Unlock()
	select {
	case w.kick <- struct{}{}:
	default:
	}
}

// take empties the pending set and returns it, sorted.
func (w *wakeups) take() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	queues := slices.Sorted(maps.Keys(w.pending))
	clear(w.pending)
	return queues
}

// RunWakeups sends announcements to other brokers and delivers theirs to lease
// streams until ctx ends. Without Config.Wakeups it just waits.
func (s *Service) RunWakeups(ctx context.Context) error {
	if s.cfg.Wakeups == nil {
		<-ctx.Done()
		return ctx.Err()
	}
	listeners := s.cfg.Listeners
	if listeners == nil {
		if l, ok := s.cfg.Wakeups.(store.Listener); ok {
			listeners = []store.Listener{l}
		}
	}
	var wg sync.WaitGroup
	wg.Go(func() { s.announceLoop(ctx) })
	for i, l := range listeners {
		logger := s.cfg.Logger
		if len(listeners) > 1 {
			logger = logger.With("shard", i)
		}
		wg.Go(func() { s.listenLoop(ctx, l, logger) })
	}
	wg.Wait()
	return ctx.Err()
}

func (s *Service) announceLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wakes.kick:
		}
		queues := s.wakes.take()
		if len(queues) == 0 {
			continue
		}
		actx, cancel := context.WithTimeout(ctx, announceTimeout)
		err := s.cfg.Wakeups.Announce(actx, queues)
		cancel()
		if err != nil && ctx.Err() == nil {
			// Debug: other brokers poll, and RPCs report an outage.
			s.cfg.Logger.DebugContext(ctx, "wakeup announcement failed; other brokers will poll",
				"queues", queues, "err", err)
		}
	}
}

// listenLoop runs l, reconnecting with backoff until ctx ends.
func (s *Service) listenLoop(ctx context.Context, l store.Listener, logger *slog.Logger) {
	delay := listenRetryMin
	// lost is when the listener went down; zero while up. Single goroutine.
	var lost time.Time
	for {
		started := time.Now()
		err := l.Listen(ctx, func(queue string) {
			s.wakes.wake(queue)
			if queue != "" {
				return
			}
			// Report readiness after the reconnect wake has been delivered.
			logger.DebugContext(ctx, "wakeup listener ready")
			if !lost.IsZero() {
				logger.InfoContext(ctx, "wakeup listener reconnected",
					"down_for", time.Since(lost).Round(time.Millisecond).String())
				lost = time.Time{}
			}
		})
		if ctx.Err() != nil {
			return
		}
		if lost.IsZero() {
			lost = time.Now()
		}
		if time.Since(started) > listenRetryMax {
			delay = listenRetryMin // it was up for a while: this is a new failure
		}
		logger.WarnContext(ctx, "wakeup listener stopped; lease streams poll until it reconnects",
			"err", err, "retry_in", delay.String())
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(2*delay, listenRetryMax)
	}
}
