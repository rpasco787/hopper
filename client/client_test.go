package client

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"github.com/rpasco787/hopper/internal/broker"
	"github.com/rpasco787/hopper/internal/store"
)

func TestSpecMarshalsAStructPayload(t *testing.T) {
	t.Parallel()

	type payload struct {
		Order int    `json:"order"`
		Note  string `json:"note"`
	}
	at := time.Now().Add(time.Hour)
	got, err := spec(Job{
		Queue: "orders", Payload: payload{Order: 7, Note: "x"}, Priority: -3,
		RunAt: at, MaxAttempts: 9, IdempotencyKey: "k",
	})
	require.NoError(t, err)
	require.Equal(t, "orders", got.GetQueue())
	require.JSONEq(t, `{"order":7,"note":"x"}`, string(got.GetPayload()))
	require.Equal(t, int32(-3), got.GetPriority())
	require.Equal(t, int32(9), got.GetMaxAttempts())
	require.Equal(t, at.UnixMicro(), got.GetRunAt().AsTime().UnixMicro())
	require.Equal(t, "k", got.GetIdempotencyKey())
}

// TestSpecLeavesUnsetFieldsAbsent: an absent field is what makes the broker
// apply its default.
func TestSpecLeavesUnsetFieldsAbsent(t *testing.T) {
	t.Parallel()

	got, err := spec(Job{Queue: "q"})
	require.NoError(t, err)
	require.Nil(t, got.GetPayload(), "a nil payload is absent, not the JSON null")
	require.Nil(t, got.GetRunAt())
	require.Nil(t, got.IdempotencyKey)
}

func TestSpecSendsRawJSONUntouched(t *testing.T) {
	t.Parallel()

	got, err := spec(Job{Queue: "q", Payload: json.RawMessage(`{"a":  1}`)})
	require.NoError(t, err)
	require.JSONEq(t, `{"a":1}`, string(got.GetPayload()))
}

func TestSpecReturnsMarshalErrors(t *testing.T) {
	t.Parallel()

	_, err := spec(Job{Queue: "q", Payload: make(chan int)})
	require.ErrorContains(t, err, "marshal payload")

	_, err = spec(Job{Queue: "q", Payload: json.RawMessage(`{`)})
	require.ErrorContains(t, err, "marshal payload", "malformed raw JSON is caught before the wire")
}

// TestEnqueueBatchNamesTheBadItem: a zero Client proves the failure precedes any RPC.
func TestEnqueueBatchNamesTheBadItem(t *testing.T) {
	t.Parallel()

	_, err := (&Client{}).EnqueueBatch(context.Background(), []Job{
		{Queue: "a"},
		{Queue: "b", Payload: make(chan int)},
	})
	require.ErrorContains(t, err, "jobs[1]")
}

func TestWrapPreservesStatus(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		code     codes.Code
		sentinel error
	}{
		{codes.NotFound, ErrNotFound},
		{codes.FailedPrecondition, ErrTerminal},
	} {
		err := wrap("test", status.Error(tc.code, "detail"))
		require.ErrorIs(t, err, tc.sentinel)
		require.Equal(t, tc.code, status.Code(err))
	}
}

// Other codes keep their status and match neither sentinel.
func TestWrapPassesOtherCodesThrough(t *testing.T) {
	t.Parallel()

	for _, code := range []codes.Code{codes.Aborted, codes.Internal, codes.ResourceExhausted, codes.Unavailable, codes.InvalidArgument} {
		err := wrap("test", status.Error(code, "detail"))
		require.Equal(t, code, status.Code(err))
		require.NotErrorIs(t, err, ErrNotFound)
		require.NotErrorIs(t, err, ErrTerminal)
	}
}

// enqueueOnlyStore serves just enough for the Dial tests; other methods panic.
type enqueueOnlyStore struct{ store.Store }

func (enqueueOnlyStore) Enqueue(_ context.Context, p store.EnqueueParams) (store.Job, bool, error) {
	now := time.Now().UTC()
	return store.Job{ID: uuid.New(), Queue: p.Queue, State: store.StateAvailable, RunAt: now, CreatedAt: now, UpdatedAt: now}, true, nil
}

func (enqueueOnlyStore) GetJob(context.Context, uuid.UUID) (store.Job, error) {
	return store.Job{}, store.ErrNotFound
}

func serve(t *testing.T, st store.Store) string {
	t.Helper()
	return serveWith(t, st, broker.Config{})
}

func serveWith(t *testing.T, st store.Store, cfg broker.Config, opts ...grpc.ServerOption) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := broker.NewServer(st, cfg, opts...)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return lis.Addr().String()
}

// TestDialDefaultsToPlaintextAlongsideOtherOptions: a non-credential option
// must not knock out the plaintext default (grpc.NewClient needs one).
func TestDialDefaultsToPlaintextAlongsideOtherOptions(t *testing.T) {
	t.Parallel()

	c, err := Dial(serve(t, enqueueOnlyStore{}), grpc.WithUserAgent("test"))
	require.NoError(t, err)
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := c.Enqueue(ctx, Job{Queue: "q"})
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, res.ID)
	require.False(t, res.Deduplicated)

	_, err = c.GetJob(ctx, uuid.New())
	require.ErrorIs(t, err, ErrNotFound, "the broker's NotFound reaches the caller as the sentinel")
}

// recordingCreds notes that it was used, then fails the handshake.
type recordingCreds struct {
	credentials.TransportCredentials // nil; only what grpc calls before a handshake is implemented
	handshakes                       chan struct{}
}

func (r *recordingCreds) ClientHandshake(_ context.Context, _ string, conn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn.Close()
	select {
	case r.handshakes <- struct{}{}:
	default:
	}
	return nil, nil, context.Canceled
}
func (r *recordingCreds) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{SecurityProtocol: "recording"}
}
func (r *recordingCreds) Clone() credentials.TransportCredentials { return r }

func TestDialLetsExplicitCredentialsOverrideTheDefault(t *testing.T) {
	t.Parallel()

	// A bare TCP listener that accepts and does nothing.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
		}
	}()

	creds := &recordingCreds{handshakes: make(chan struct{}, 1)}
	c, err := Dial(lis.Addr().String(), grpc.WithTransportCredentials(creds))
	require.NoError(t, err)
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = c.GetJob(ctx, uuid.New())
	require.Error(t, err, "the handshake was refused, so the call cannot succeed")

	select {
	case <-creds.handshakes:
	default:
		t.Fatal("the caller's credentials were never used: the plaintext default won")
	}
}

// countingStore answers GetJob with NotFound and counts the calls.
type countingStore struct {
	store.Store
	calls atomic.Int32
}

func (s *countingStore) GetJob(context.Context, uuid.UUID) (store.Job, error) {
	s.calls.Add(1)
	return store.Job{}, store.ErrNotFound
}

// twoBrokers resolves one target to both addresses, as DNS would.
func twoBrokers(a, b string) (string, grpc.DialOption) {
	r := manual.NewBuilderWithScheme("hoppertest")
	r.InitialState(resolver.State{Endpoints: []resolver.Endpoint{
		{Addresses: []resolver.Address{{Addr: a}}},
		{Addresses: []resolver.Address{{Addr: b}}},
	}})
	return "hoppertest:///brokers", grpc.WithResolvers(r)
}

// TestDialSpreadsCallsAcrossEveryResolvedBroker: calls reach every broker, not
// just the first (as pick_first would).
func TestDialSpreadsCallsAcrossEveryResolvedBroker(t *testing.T) {
	t.Parallel()

	a, b := &countingStore{}, &countingStore{}
	target, resolve := twoBrokers(serve(t, a), serve(t, b))
	c, err := Dial(target, resolve)
	require.NoError(t, err)
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Round robin skips a broker until its connection is ready.
	require.Eventually(t, func() bool {
		if _, err := c.GetJob(ctx, uuid.New()); !errors.Is(err, ErrNotFound) {
			return false
		}
		return a.calls.Load() > 0 && b.calls.Load() > 0
	}, 5*time.Second, 5*time.Millisecond, "every call went to one broker")
}

// connEvents counts transports opened and closed. As a server option it sees
// the broker's side; as a dial option, the client's.
type connEvents struct{ begins, ends atomic.Int32 }

func (c *connEvents) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (c *connEvents) HandleRPC(context.Context, stats.RPCStats)                         {}
func (c *connEvents) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (c *connEvents) HandleConn(_ context.Context, s stats.ConnStats) {
	switch s.(type) {
	case *stats.ConnBegin:
		c.begins.Add(1)
	case *stats.ConnEnd:
		c.ends.Add(1)
	}
}

// TestIdleConnectionSurvivesKeepalive: the broker's keepalive policy allows
// the client's 10s pings. Under gRPC's default enforcement the connection
// would get GOAWAY "too_many_pings" about 40s in, so it must survive a minute.
func TestIdleConnectionSurvivesKeepalive(t *testing.T) {
	if testing.Short() {
		t.Skip("waits a minute through keepalive pings")
	}
	t.Parallel()

	events := &connEvents{}
	c, err := Dial(serveWith(t, enqueueOnlyStore{}, broker.Config{}, grpc.StatsHandler(events)))
	require.NoError(t, err)
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = c.GetJob(ctx, uuid.New())
	require.ErrorIs(t, err, ErrNotFound)
	require.Never(t, func() bool { return events.ends.Load() > 0 }, time.Minute, 500*time.Millisecond,
		"the broker closed an idle connection that was only pinging")
	require.Equal(t, int32(1), events.begins.Load())
}

// freezer is a TCP proxy that can go silent without closing anything, like a
// dead broker or network path.
type freezer struct {
	lis    net.Listener
	target string
	frozen atomic.Bool
}

func startFreezer(t *testing.T, target string) *freezer {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	f := &freezer{lis: lis, target: target}
	t.Cleanup(func() { lis.Close() })
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			go f.pipe(c)
		}
	}()
	return f
}

func (f *freezer) addr() string { return f.lis.Addr().String() }

func (f *freezer) pipe(client net.Conn) {
	server, err := net.Dial("tcp", f.target)
	if err != nil {
		client.Close()
		return
	}
	forward := func(dst, src net.Conn) {
		defer dst.Close()
		buf := make([]byte, 32<<10)
		for {
			n, err := src.Read(buf)
			if err != nil {
				return
			}
			if f.frozen.Load() {
				continue // dropped, as on a dead path; the proxy is never thawed
			}
			if _, err := dst.Write(buf[:n]); err != nil {
				return
			}
		}
	}
	go forward(server, client)
	go forward(client, server)
}

// TestSilentBrokerIsNoticedInAboutFifteenSeconds: an unanswered ping (10s)
// plus its timeout (5s) closes the connection.
func TestSilentBrokerIsNoticedInAboutFifteenSeconds(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for a keepalive timeout")
	}
	t.Parallel()

	proxy := startFreezer(t, serve(t, enqueueOnlyStore{}))
	events := &connEvents{}
	c, err := Dial(proxy.addr(), grpc.WithStatsHandler(events))
	require.NoError(t, err)
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = c.GetJob(ctx, uuid.New())
	require.ErrorIs(t, err, ErrNotFound)
	proxy.frozen.Store(true)
	frozenAt := time.Now()
	require.Eventually(t, func() bool { return events.ends.Load() > 0 }, 25*time.Second, 100*time.Millisecond,
		"the client never noticed the silent broker")
	took := time.Since(frozenAt)
	t.Logf("silent broker noticed after %s", took.Round(100*time.Millisecond))
	require.Less(t, took, 17*time.Second, "Time + Timeout is 15s")
}

// TestConnectionAgeFindsANewBroker: a client re-resolves only when a
// connection closes or gets GOAWAY, so a broker added later is found only via
// MaxConnectionAge. The first subtest is the control.
func TestConnectionAgeFindsANewBroker(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		age   time.Duration
		finds bool
	}{
		{"without a connection age", 0, false},
		{"with a connection age", 200 * time.Millisecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a, b := &countingStore{}, &countingStore{}
			addrA := serveWith(t, a, broker.Config{MaxConnectionAge: tc.age})
			addrB := serve(t, b)

			first := resolver.Endpoint{Addresses: []resolver.Address{{Addr: addrA}}}
			added := resolver.Endpoint{Addresses: []resolver.Address{{Addr: addrB}}}
			r := manual.NewBuilderWithScheme("hoppertest")
			r.InitialState(resolver.State{Endpoints: []resolver.Endpoint{first}})
			r.ResolveNowCallback = func(resolver.ResolveNowOptions) {
				// Not inline: updating state from inside ResolveNow can
				// deadlock the channel.
				go r.UpdateState(resolver.State{Endpoints: []resolver.Endpoint{first, added}})
			}
			c, err := Dial("hoppertest:///brokers", grpc.WithResolvers(r))
			require.NoError(t, err)
			defer c.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			reachedB := func() bool {
				_, _ = c.GetJob(ctx, uuid.New())
				return b.calls.Load() > 0
			}
			if tc.finds {
				require.Eventually(t, reachedB, 5*time.Second, 10*time.Millisecond,
					"the added broker never got a call")
			} else {
				require.Never(t, reachedB, time.Second, 10*time.Millisecond,
					"the client found the added broker without being told to look")
			}
		})
	}
}
