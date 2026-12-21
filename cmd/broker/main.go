// Command broker serves the hopper.v1 gRPC API over a PostgreSQL store, runs
// the reaper, promoter and janitor sweeps and the cron scheduler, and shuts
// down on SIGTERM/SIGINT.
//
// The API is plaintext and unauthenticated; it binds loopback by default.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
	// The distroless runtime image ships no zoneinfo; cron timezones need it.
	_ "time/tzdata"

	grpcprom "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"

	"github.com/rpasco787/hopper/internal/broker"
	"github.com/rpasco787/hopper/internal/debughttp"
	"github.com/rpasco787/hopper/internal/metrics"
	"github.com/rpasco787/hopper/internal/scheduler"
	"github.com/rpasco787/hopper/internal/store"
	"github.com/rpasco787/hopper/internal/store/postgres"
	"github.com/rpasco787/hopper/internal/store/sharded"
	"github.com/rpasco787/hopper/internal/sweep"
)

type config struct {
	dsn, listen, metricsListen, debugListen, logLevel                       string
	metricsQueues                                                           []string
	leaseDuration, reaperInterval, pollInterval, retention, shutdownTimeout time.Duration
	leaseStreamMaxAge, maxConnectionAge                                     time.Duration
	maxLeaseBatch, dbMaxConns, confirmBatch, confirmFlights                 int

	// shardDSNs is one DSN per shard, in shard order; when set, dsn is empty.
	shardDSNs []string

	scheduler         bool
	schedulerInterval time.Duration
	cronFile          string
	// schedules is nil when no cron file was given: cron_schedules stays unmanaged.
	schedules []scheduler.Definition
}

// envVars maps each flag to its environment variable; a command-line flag wins.
var envVars = [][2]string{
	{"confirm-batch", "HOPPER_CONFIRM_BATCH"}, {"confirm-flights", "HOPPER_CONFIRM_FLIGHTS"},
	{"dsn", "HOPPER_DSN"}, {"listen", "HOPPER_LISTEN"}, {"log-level", "HOPPER_LOG_LEVEL"},
	{"metrics-listen", "HOPPER_METRICS_LISTEN"}, {"metrics-queues", "HOPPER_METRICS_QUEUES"},
	{"lease-duration", "HOPPER_LEASE_DURATION"}, {"reaper-interval", "HOPPER_REAPER_INTERVAL"},
	{"poll-interval", "HOPPER_POLL_INTERVAL"}, {"retention", "HOPPER_RETENTION"},
	{"shutdown-timeout", "HOPPER_SHUTDOWN_TIMEOUT"}, {"max-lease-batch", "HOPPER_MAX_LEASE_BATCH"},
	{"scheduler", "HOPPER_SCHEDULER"}, {"scheduler-interval", "HOPPER_SCHEDULER_INTERVAL"},
	{"cron-file", "HOPPER_CRON_FILE"}, {"debug-listen", "HOPPER_DEBUG_LISTEN"},
	{"db-max-conns", "HOPPER_DB_MAX_CONNS"}, {"shard-dsns", "HOPPER_SHARD_DSNS"},
	{"lease-stream-max-age", "HOPPER_LEASE_STREAM_MAX_AGE"}, {"max-connection-age", "HOPPER_MAX_CONNECTION_AGE"},
}

const MaxMetricsQueues = 100

// DefaultDBMaxConns sizes each broker's PostgreSQL pool. pgxpool's default
// (CPU count) starved a broker serving 64 worker slots; 16 was the smallest
// size within 5% of the best measured drain. Brokers times this must fit
// max_connections.
const DefaultDBMaxConns = 16

// DefaultDBConnectTimeout bounds new connections whose DSN sets no
// connect_timeout. The wakeup listener and scheduler election run under the
// broker's lifetime, so after a failover a dial to a dead address would
// otherwise hang for minutes.
const DefaultDBConnectTimeout = 5 * time.Second

// probeInterval and probeTimeout pace each shard's health probe
// (docs/design/sharding.md).
const (
	probeInterval = 500 * time.Millisecond
	probeTimeout  = time.Second
)

// dsns is every database the broker uses, in shard order.
func (c config) dsns() []string {
	if len(c.shardDSNs) > 0 {
		return c.shardDSNs
	}
	return []string{c.dsn}
}

func poolConfig(dsn string, maxConns int) (*pgxpool.Config, error) {
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	pc.MaxConns = int32(maxConns)
	if pc.ConnConfig.ConnectTimeout == 0 {
		pc.ConnConfig.ConnectTimeout = DefaultDBConnectTimeout
	}
	return pc, nil
}

// minDBMaxConns leaves one connection for queries after the long-held ones:
// the wakeup listener's, and the scheduler leader's.
func minDBMaxConns(scheduler bool) int {
	n := 2
	if scheduler {
		n++
	}
	return n
}

// parseConfig resolves flags and environment into a validated config, before
// any pool or listener opens.
func parseConfig(args []string) (config, error) {
	var c config
	var metricsQueues, shardDSNs string
	fs := flag.NewFlagSet("broker", flag.ContinueOnError)
	fs.StringVar(&c.dsn, "dsn", "", "PostgreSQL connection string (HOPPER_DSN)")
	fs.StringVar(&shardDSNs, "shard-dsns", "", "space-separated postgres:// URLs, one per shard, in shard order; replaces -dsn (HOPPER_SHARD_DSNS)")
	fs.StringVar(&c.listen, "listen", "127.0.0.1:9090", "trusted-network gRPC address (HOPPER_LISTEN)")
	fs.StringVar(&c.metricsListen, "metrics-listen", "127.0.0.1:9091", "Prometheus HTTP address; empty disables metrics (HOPPER_METRICS_LISTEN)")
	fs.StringVar(&c.debugListen, "debug-listen", "", "pprof HTTP address; empty disables profiling (HOPPER_DEBUG_LISTEN)")
	fs.StringVar(&metricsQueues, "metrics-queues", "", "comma-separated queue metric allowlist (HOPPER_METRICS_QUEUES)")
	fs.StringVar(&c.logLevel, "log-level", "info", "debug/info/warn/error (HOPPER_LOG_LEVEL)")
	fs.DurationVar(&c.leaseDuration, "lease-duration", broker.DefaultLeaseDuration, "default visibility timeout (HOPPER_LEASE_DURATION)")
	fs.DurationVar(&c.reaperInterval, "reaper-interval", time.Second, "reaper tick (HOPPER_REAPER_INTERVAL)")
	fs.DurationVar(&c.pollInterval, "poll-interval", broker.DefaultPollInterval, "empty-queue poll interval (HOPPER_POLL_INTERVAL)")
	fs.DurationVar(&c.retention, "retention", 24*time.Hour, "positive finished-job retention window (HOPPER_RETENTION)")
	fs.DurationVar(&c.shutdownTimeout, "shutdown-timeout", 30*time.Second, "RPC drain deadline (HOPPER_SHUTDOWN_TIMEOUT)")
	fs.IntVar(&c.maxLeaseBatch, "max-lease-batch", broker.DefaultLeaseBatch, "rows per lease query (HOPPER_MAX_LEASE_BATCH)")
	fs.IntVar(&c.dbMaxConns, "db-max-conns", DefaultDBMaxConns, "PostgreSQL connections per broker (HOPPER_DB_MAX_CONNS)")
	fs.IntVar(&c.confirmBatch, "confirm-batch", broker.DefaultConfirmBatch,
		"most Acks, or Heartbeats, one statement applies; 1 applies each alone; 64 (the default) batches them (HOPPER_CONFIRM_BATCH)")
	fs.IntVar(&c.confirmFlights, "confirm-flights", broker.DefaultConfirmFlights,
		"confirmation statements of each kind run at once (HOPPER_CONFIRM_FLIGHTS)")
	fs.DurationVar(&c.leaseStreamMaxAge, "lease-stream-max-age", broker.DefaultLeaseStreamMaxAge,
		"end each lease stream after about this long so workers re-spread across brokers; 0 never (HOPPER_LEASE_STREAM_MAX_AGE)")
	fs.DurationVar(&c.maxConnectionAge, "max-connection-age", broker.DefaultMaxConnectionAge,
		"recycle client connections after about this long so clients find new brokers; 0 never (HOPPER_MAX_CONNECTION_AGE)")
	fs.BoolVar(&c.scheduler, "scheduler", true, "run the cron scheduler in this process (HOPPER_SCHEDULER)")
	fs.DurationVar(&c.schedulerInterval, "scheduler-interval", 5*time.Second, "leadership retry and tick period (HOPPER_SCHEDULER_INTERVAL)")
	fs.StringVar(&c.cronFile, "cron-file", "", "JSON schedule declarations; empty leaves cron_schedules unmanaged (HOPPER_CRON_FILE)")
	// Parse flags first so a supplied flag wins even over an invalid env value.
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if fs.NArg() != 0 {
		return c, errors.New("unexpected positional arguments")
	}
	supplied := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { supplied[f.Name] = true })
	for _, pair := range envVars {
		if v, ok := os.LookupEnv(pair[1]); ok && !supplied[pair[0]] {
			if err := fs.Set(pair[0], v); err != nil {
				return c, fmt.Errorf("invalid %s", pair[1]) // no DSN/value leakage
			}
		}
	}
	if shardDSNs != "" {
		if c.dsn != "" {
			return c, errors.New("set -dsn or -shard-dsns, not both")
		}
		c.shardDSNs = strings.Fields(shardDSNs)
		if len(c.shardDSNs) < 2 {
			return c, errors.New("-shard-dsns needs two or more DSNs; use -dsn for one database")
		}
		if len(c.shardDSNs) > store.MaxShards {
			return c, fmt.Errorf("-shard-dsns lists more than %d shards", store.MaxShards)
		}
		seen := map[string]bool{}
		for i, d := range c.shardDSNs {
			if !strings.HasPrefix(d, "postgres://") && !strings.HasPrefix(d, "postgresql://") {
				return c, fmt.Errorf("-shard-dsns entry %d must be a postgres:// URL", i) // never echo the DSN
			}
			if strings.Contains(d, "pool_max_conns") {
				return c, errors.New("set -db-max-conns rather than pool_max_conns in the DSN")
			}
			if seen[d] {
				return c, fmt.Errorf("-shard-dsns entry %d repeats an earlier one", i)
			}
			seen[d] = true
		}
	} else if c.dsn == "" {
		return c, errors.New("-dsn or HOPPER_DSN is required")
	}
	if strings.Contains(c.dsn, "pool_max_conns") {
		return c, errors.New("set -db-max-conns rather than pool_max_conns in the DSN")
	}
	if c.listen == "" {
		return c, errors.New("listen address is required")
	}
	if c.metricsListen != "" {
		if _, _, err := net.SplitHostPort(c.metricsListen); err != nil {
			return c, errors.New("invalid metrics-listen address")
		}
	}
	if c.debugListen != "" {
		if _, _, err := net.SplitHostPort(c.debugListen); err != nil {
			return c, errors.New("invalid debug-listen address")
		}
	}
	if metricsQueues != "" {
		seen := make(map[string]struct{})
		for _, raw := range strings.Split(metricsQueues, ",") {
			queue := strings.TrimSpace(raw)
			if queue == "" {
				return c, errors.New("metrics-queues contains an empty entry")
			}
			if queue == "_other" {
				return c, errors.New("metrics-queues contains the reserved queue")
			}
			if _, duplicate := seen[queue]; duplicate {
				return c, errors.New("metrics-queues contains a duplicate")
			}
			seen[queue] = struct{}{}
			c.metricsQueues = append(c.metricsQueues, queue)
			if len(c.metricsQueues) > MaxMetricsQueues {
				return c, fmt.Errorf("metrics-queues exceeds the maximum of %d", MaxMetricsQueues)
			}
		}
	}
	if _, err := parseLevel(c.logLevel); err != nil {
		return c, err
	}
	for _, d := range []struct {
		name  string
		value time.Duration
	}{
		{"lease-duration", c.leaseDuration}, {"reaper-interval", c.reaperInterval},
		{"poll-interval", c.pollInterval}, {"retention", c.retention}, {"shutdown-timeout", c.shutdownTimeout},
		{"scheduler-interval", c.schedulerInterval},
	} {
		if d.value <= 0 {
			return c, fmt.Errorf("%s must be positive", d.name)
		}
	}
	for _, d := range []struct {
		name  string
		value time.Duration
	}{{"lease-stream-max-age", c.leaseStreamMaxAge}, {"max-connection-age", c.maxConnectionAge}} {
		if d.value < 0 {
			return c, fmt.Errorf("%s must not be negative", d.name)
		}
	}
	if c.confirmBatch <= 0 {
		return c, errors.New("confirm-batch must be positive")
	}
	if c.confirmFlights <= 0 {
		return c, errors.New("confirm-flights must be positive")
	}
	if c.maxLeaseBatch <= 0 {
		return c, errors.New("max-lease-batch must be positive")
	}
	if c.dbMaxConns <= 0 {
		return c, errors.New("db-max-conns must be positive")
	}
	if c.dbMaxConns > math.MaxInt32 {
		return c, fmt.Errorf("db-max-conns exceeds %d", math.MaxInt32)
	}
	if floor := minDBMaxConns(c.scheduler); c.dbMaxConns < floor {
		return c, fmt.Errorf("db-max-conns must be at least %d with -scheduler=%t", floor, c.scheduler)
	}
	if c.cronFile != "" {
		defs, err := scheduler.LoadFile(c.cronFile)
		if err != nil {
			return c, err
		}
		c.schedules = defs
	}
	return c, nil
}

// awaitServing waits until gRPC serving ends, metrics serving fails, or ctx
// ends. A clean metrics shutdown is ignored: it may race ordinary shutdown.
func awaitServing(ctx context.Context, serveErr, metricsErr <-chan error) (err error, served bool) {
	for {
		select {
		case err = <-serveErr:
			return err, true
		case err = <-metricsErr:
			if errors.Is(err, http.ErrServerClosed) {
				metricsErr = nil
				continue
			}
			return err, false
		case <-ctx.Done():
			return nil, false
		}
	}
}

// finalServingError joins the cause of shutdown with the gRPC server's result,
// waiting for that result if something else ended serving.
func finalServingError(servingErr error, served bool, serveErr <-chan error, shutdownErr, metricsShutdownErr error) error {
	if !served {
		servingErr = errors.Join(servingErr, <-serveErr)
	}
	return errors.Join(servingErr, shutdownErr, metricsShutdownErr)
}

func parseLevel(level string) (slog.Level, error) {
	var l slog.Level
	if err := l.UnmarshalText([]byte(level)); err != nil {
		return 0, fmt.Errorf("invalid log level %q (want debug, info, warn or error)", level)
	}
	return l, nil
}

func newLogger(level string) (*slog.Logger, error) {
	l, err := parseLevel(level)
	if err != nil {
		return nil, err
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: l})), nil
}

// isLoopback reports whether addr binds only the local machine; an empty or
// unspecified host does not.
func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintf(os.Stderr, "broker: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cfg, err := parseConfig(args)
	if err != nil {
		return err
	}
	logger, err := newLogger(cfg.logLevel)
	if err != nil {
		return err
	}
	slog.SetDefault(logger)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	// One pool per database, each of -db-max-conns.
	dsns := cfg.dsns()
	poolCfgs := make([]*pgxpool.Config, len(dsns))
	pools := make([]*pgxpool.Pool, len(dsns))
	for i, dsn := range dsns {
		if poolCfgs[i], err = poolConfig(dsn, cfg.dbMaxConns); err != nil {
			if len(dsns) > 1 {
				return fmt.Errorf("shard %d: %w", i, err)
			}
			return err
		}
		pool, err := pgxpool.NewWithConfig(ctx, poolCfgs[i])
		if err != nil {
			if len(dsns) > 1 {
				return fmt.Errorf("shard %d: open pool: %w", i, err)
			}
			return fmt.Errorf("open pool: %w", err)
		}
		defer pool.Close()
		pools[i] = pool
	}
	stores, err := prepareShards(ctx, pools)
	if err != nil {
		return err
	}
	var (
		reg      *prometheus.Registry
		bm       *metrics.Broker
		grpcOpts []grpc.ServerOption
		grpcMet  *grpcprom.ServerMetrics
	)
	if cfg.metricsListen != "" {
		reg = metrics.NewRegistry()
		bm, err = metrics.NewBroker(reg, cfg.metricsQueues)
		if err != nil {
			return err
		}
		for i := range stores {
			stores[i] = stores[i].WithObserver(bm)
		}
		if err := metrics.RegisterPool(reg, func() metrics.PoolStat { return poolSum(pools) }); err != nil {
			return err
		}
		grpcMet, err = metrics.NewGRPCServerMetrics(reg)
		if err != nil {
			return err
		}
		grpcOpts = append(grpcOpts,
			grpc.ChainUnaryInterceptor(grpcMet.UnaryServerInterceptor()),
			grpc.ChainStreamInterceptor(grpcMet.StreamServerInterceptor()))
		logger.Info("metrics queues", "count", len(cfg.metricsQueues))
	}
	lis, err := net.Listen("tcp", cfg.listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer lis.Close()
	var metricsLis net.Listener
	if cfg.metricsListen != "" {
		metricsLis, err = net.Listen("tcp", cfg.metricsListen)
		if err != nil {
			_ = lis.Close()
			return fmt.Errorf("metrics listen: %w", err)
		}
		defer metricsLis.Close()
	}
	var debugLis net.Listener
	if cfg.debugListen != "" {
		debugLis, err = net.Listen("tcp", cfg.debugListen)
		if err != nil {
			return fmt.Errorf("debug listen: %w", err)
		}
		defer debugLis.Close()
	}
	if !isLoopback(cfg.listen) {
		logger.Warn("listening beyond loopback: the API is plaintext and unauthenticated, "+
			"so anyone who can connect can read and mutate every job, including lease tokens",
			"addr", cfg.listen)
	}
	// Over several databases, the sharded store routes each call.
	var (
		st        store.Store     = stores[0]
		announcer store.Announcer = stores[0]
		listeners []store.Listener
		sh        *sharded.Store
	)
	if len(stores) > 1 {
		shards := make([]sharded.Shard, len(stores))
		for i, s := range stores {
			shards[i] = s
		}
		if sh, err = sharded.New(shards, logger); err != nil {
			return err
		}
		st, announcer, listeners = sh, sh, sh.Listeners()
	}
	brokerCfg := broker.Config{
		ConfirmBatch: cfg.confirmBatch, ConfirmFlights: cfg.confirmFlights,
		LeaseDuration: cfg.leaseDuration, MaxLeaseBatch: cfg.maxLeaseBatch,
		PollInterval: cfg.pollInterval, Wakeups: announcer, Listeners: listeners, Logger: logger,
		LeaseStreamMaxAge: cfg.leaseStreamMaxAge, MaxConnectionAge: cfg.maxConnectionAge,
	}
	if bm != nil {
		brokerCfg.LeaseStreams = bm.LeaseStreams()
	}
	srv := broker.NewServer(st, brokerCfg, grpcOpts...)
	if grpcMet != nil {
		grpcMet.InitializeMetrics(srv)
	}

	sweepCtx, stopSweeps := context.WithCancel(context.Background())
	var sweeps sync.WaitGroup
	// This defer runs before pool.Close, including an unexpected Serve failure.
	defer func() { stopSweeps(); sweeps.Wait() }()
	// Sweeps run per shard so a down shard stalls only its own.
	for i, s := range stores {
		shardLogger := logger
		if len(stores) > 1 {
			shardLogger = logger.With("shard", i)
		}
		for _, loop := range sweep.All(s, cfg.retention) {
			if loop.Name == "reaper" {
				loop.Interval = cfg.reaperInterval
			}
			loop.Logger = shardLogger
			sweeps.Add(1)
			go func(l *sweep.Loop) {
				defer sweeps.Done()
				if err := l.Run(sweepCtx); err != nil && !errors.Is(err, context.Canceled) {
					shardLogger.Error("sweep loop stopped", "loop", l.Name, "err", err)
				}
			}(loop)
		}
	}
	if sh != nil {
		// Each prober pings its shard on a session of its own, outside the
		// pool, so a busy pool never makes a healthy shard look down.
		probes := make([]sharded.Probe, len(stores))
		for i := range stores {
			p := postgres.NewProber(poolCfgs[i].ConnConfig)
			defer p.Close()
			probes[i] = p.Probe
		}
		sweeps.Add(1)
		go func() {
			defer sweeps.Done()
			sh.Watch(sweepCtx, probes, probeInterval, probeTimeout)
		}()
	}
	sweeps.Add(1)
	go func() {
		defer sweeps.Done()
		if err := srv.RunWakeups(sweepCtx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("wakeups stopped", "err", err)
		}
	}()
	if cfg.scheduler {
		sched := &scheduler.Scheduler{
			Store: st, Interval: cfg.schedulerInterval, Logger: logger, Definitions: cfg.schedules,
		}
		sweeps.Add(1)
		go func() {
			defer sweeps.Done()
			if err := sched.Run(sweepCtx); err != nil && !errors.Is(err, context.Canceled) {
				logger.Error("scheduler stopped", "err", err)
			}
		}()
	}
	if bm != nil {
		for i, s := range stores {
			sampler := &metrics.DepthSampler{Source: s, Metrics: bm, Shard: i, Logger: logger}
			sweeps.Add(1)
			go func() {
				defer sweeps.Done()
				if err := sampler.Run(sweepCtx); err != nil && !errors.Is(err, context.Canceled) {
					logger.Error("queue depth sampler stopped", "shard", i, "err", err)
				}
			}()
		}
	}
	logger.Info("scheduler configured", "enabled", cfg.scheduler,
		"interval", cfg.schedulerInterval.String(), "definitions", len(cfg.schedules))
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(lis) }()
	var (
		httpSrv    *http.Server
		metricsErr chan error
	)
	if metricsLis != nil {
		httpSrv = metrics.NewHTTPServer(reg)
		metricsErr = make(chan error, 1)
		go func() {
			if err := httpSrv.Serve(metricsLis); err != nil {
				metricsErr <- fmt.Errorf("metrics: serve: %w", err)
				return
			}
			metricsErr <- nil
		}()
		logger.Info("metrics listening", "addr", metricsLis.Addr().String())
	}
	var debugSrv *http.Server
	if debugLis != nil {
		// A failed debug server is logged, not fatal.
		debugSrv = debughttp.NewServer()
		go func() {
			if err := debugSrv.Serve(debugLis); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("debug server stopped", "err", err)
			}
		}()
		logger.Warn("debug endpoint listening: it serves CPU, heap and goroutine profiles to anyone who can connect",
			"addr", debugLis.Addr().String())
	}
	logger.Info("broker listening", "addr", lis.Addr().String(), "shards", len(stores),
		"lease_duration", cfg.leaseDuration.String(), "reaper_interval", cfg.reaperInterval.String(),
		"retention", cfg.retention.String(), "db_max_conns", cfg.dbMaxConns,
		"lease_stream_max_age", cfg.leaseStreamMaxAge.String(), "max_connection_age", cfg.maxConnectionAge.String())

	servingErr, served := awaitServing(ctx, serveErr, metricsErr)
	stop() // restore default handling before draining; a second signal can exit
	logger.Info("shutting down", "timeout", cfg.shutdownTimeout.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
	defer cancel()
	shutdownErr := srv.Shutdown(shutdownCtx)
	stopSweeps()
	sweeps.Wait()
	if debugSrv != nil {
		_ = debugSrv.Close() // ends any profile in flight; nothing waits on it
	}
	var metricsShutdownErr error
	if httpSrv != nil {
		metricsCtx, cancelMetrics := context.WithTimeout(context.Background(), 2*time.Second)
		metricsShutdownErr = httpSrv.Shutdown(metricsCtx)
		cancelMetrics()
		if metricsShutdownErr != nil {
			metricsShutdownErr = errors.Join(metricsShutdownErr, httpSrv.Close())
		}
	}
	if err := finalServingError(servingErr, served, serveErr, shutdownErr, metricsShutdownErr); err != nil {
		return err
	}
	logger.Info("shutdown complete")
	return nil
}
