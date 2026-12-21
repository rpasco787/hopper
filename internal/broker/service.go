package broker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
	"github.com/rpasco787/hopper/internal/store"
)

// Defaults for unset knobs; cmd/broker overrides them from flags.
const (
	// DefaultConfirmBatch and DefaultConfirmFlights size the confirmation
	// batchers (docs/design/confirmation-batching.md).
	DefaultConfirmBatch   = 64
	DefaultConfirmFlights = 2

	MaxMessageBytes      = 4 << 20 // explicit transport ceiling; not an atomicity guarantee
	DefaultLeaseDuration = 30 * time.Second
	DefaultLeaseBatch    = 32
	DefaultPollInterval  = 250 * time.Millisecond
	DefaultListLimit     = 100
	MaxListLimit         = 1000

	// cmd/broker's defaults; a Service built with zero values never ages out.
	DefaultLeaseStreamMaxAge = 5 * time.Minute
	DefaultMaxConnectionAge  = 5 * time.Minute
)

// Gauge is the part of a Prometheus gauge the service uses.
type Gauge interface {
	Inc()
	Dec()
}

type nopGauge struct{}

func (nopGauge) Inc() {}
func (nopGauge) Dec() {}

// Config is the request-independent behaviour of a Service.
type Config struct {
	// LeaseDuration is used when a stream or heartbeat does not ask for one.
	LeaseDuration time.Duration
	// MaxLeaseBatch caps rows per database call, not deliveries outstanding.
	MaxLeaseBatch int
	// PollInterval is how long an idle lease stream waits unless woken; it
	// covers lost wakeups and jobs that appear without an Enqueue (delays, retries).
	PollInterval time.Duration
	// LeaseStreamMaxAge ends each lease stream with UNAVAILABLE after about
	// this long (±10%), once its leased rows are sent. Zero disables.
	LeaseStreamMaxAge time.Duration
	// MaxConnectionAge sends GOAWAY after about this long (±10%) so clients
	// re-resolve. Grace is unlimited: lease streams end themselves. Zero disables.
	MaxConnectionAge time.Duration
	// ConfirmBatch caps Acks or Heartbeats per statement; 1 disables
	// batching. Batching needs a store.BatchConfirmer; NewService warns
	// otherwise.
	ConfirmBatch int
	// ConfirmFlights is how many confirmation statements of each kind run at
	// once.
	ConfirmFlights int

	// Wakeups carries this broker's enqueue announcements to the others. Nil
	// keeps them within this broker.
	Wakeups store.Announcer
	// Listeners deliver other brokers' announcements, one per shard. Nil uses
	// Wakeups if it is also a store.Listener.
	Listeners []store.Listener
	Logger    *slog.Logger
	// LeaseStreams counts open lease streams. Nil counts nothing.
	LeaseStreams Gauge
}

// Service implements hopperv1.HopperServiceServer over a store.Store.
type Service struct {
	hopperv1.UnimplementedHopperServiceServer

	store store.Store
	cfg   Config

	// shutdown is closed on drain; lease streams return Unavailable on it.
	shutdown  chan struct{}
	drainOnce sync.Once

	// auxActive counts auxiliary stream handlers (health Watch, reflection).
	auxActive atomic.Int32

	wakes *wakeups
	// router is nil unless the store has more than one shard.
	router store.ShardRouter
	// acks and extends hold one batcher per shard; nil confirms one call at a time.
	acks    []*batcher[store.LeaseRef]
	extends []*batcher[store.Extension]
}

// NewService returns a Service. Zero values in cfg take the package defaults.
func NewService(st store.Store, cfg Config) *Service {
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = DefaultLeaseDuration
	}
	if cfg.MaxLeaseBatch <= 0 {
		cfg.MaxLeaseBatch = DefaultLeaseBatch
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.LeaseStreams == nil {
		cfg.LeaseStreams = nopGauge{}
	}
	if cfg.ConfirmBatch <= 0 {
		cfg.ConfirmBatch = DefaultConfirmBatch
	}
	if cfg.ConfirmFlights <= 0 {
		cfg.ConfirmFlights = DefaultConfirmFlights
	}
	svc := &Service{store: st, cfg: cfg, shutdown: make(chan struct{}), wakes: newWakeups()}
	shards := 1
	if r, ok := st.(store.ShardRouter); ok && r.Shards() > 1 {
		svc.router, shards = r, r.Shards()
	}
	if cfg.ConfirmBatch > 1 {
		if bc, ok := st.(store.BatchConfirmer); ok {
			for range shards {
				svc.acks = append(svc.acks, newBatcher(cfg.ConfirmBatch, cfg.ConfirmFlights, bc.AckMany))
				svc.extends = append(svc.extends, newBatcher(cfg.ConfirmBatch, cfg.ConfirmFlights, bc.ExtendLeaseMany))
			}
			cfg.Logger.Info("confirmation batching on", "batch", cfg.ConfirmBatch, "flights", cfg.ConfirmFlights, "shards", shards)
		} else {
			// A wrapper that embeds store.Store hides BatchConfirmer.
			cfg.Logger.Warn("confirmation batching off: the store cannot batch, so each Ack and Heartbeat is its own statement",
				"confirm_batch", cfg.ConfirmBatch, "store", fmt.Sprintf("%T", st))
		}
	}
	return svc
}

// Drain tells every lease stream to finish. It is safe to call more than once.
func (s *Service) Drain() {
	s.drainOnce.Do(func() { close(s.shutdown) })
}

// fail logs err in full and returns the client-safe status.
func (s *Service) fail(ctx context.Context, op string, err error, attrs ...any) error {
	out := toStatus(err)
	switch status.Code(out) {
	case codes.Internal:
		s.cfg.Logger.ErrorContext(ctx, "rpc failed",
			append([]any{"rpc", op, "err", err}, attrs...)...)
	case codes.Unavailable:
		// Warn, not debug: operators need to see a database outage.
		s.cfg.Logger.WarnContext(ctx, "rpc unavailable",
			append([]any{"rpc", op, "err", err}, attrs...)...)
	default:
		s.cfg.Logger.DebugContext(ctx, "rpc rejected",
			append([]any{"rpc", op, "code", status.Code(out).String()}, attrs...)...)
	}
	return out
}
