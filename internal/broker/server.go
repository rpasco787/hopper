package broker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
	"github.com/rpasco787/hopper/internal/store"
)

// Server is a grpc.Server with hopper's services registered and a shutdown
// sequence that terminates.
type Server struct {
	grpc    *grpc.Server
	service *Service
	health  *health.Server
}

// NewServer registers the hopper service, health and reflection. Caller
// interceptors in opts run outermost; the server's own options come after and
// win, so callers cannot override size limits or keepalive (see lifetime.go).
// Reflection exposes descriptors only, so grpcurl works without a .proto.
func NewServer(st store.Store, cfg Config, opts ...grpc.ServerOption) *Server {
	svc := NewService(st, cfg)
	g := grpc.NewServer(slices.Concat(opts, lifetimeOptions(cfg), []grpc.ServerOption{
		grpc.MaxRecvMsgSize(MaxMessageBytes), grpc.MaxSendMsgSize(MaxMessageBytes),
		grpc.ChainStreamInterceptor(svc.drainStreams),
	})...)

	hopperv1.RegisterHopperServiceServer(g, svc)

	h := health.NewServer()
	// "" is the overall check Kubernetes' grpc probe uses by default.
	h.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	h.SetServingStatus(hopperv1.HopperService_ServiceDesc.ServiceName,
		grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(g, h)

	reflection.Register(g)

	return &Server{grpc: g, service: svc, health: h}
}

// RunWakeups carries enqueue wakeups between brokers until ctx ends. Run it
// beside Serve.
func (s *Server) RunWakeups(ctx context.Context) error { return s.service.RunWakeups(ctx) }

// GetServiceInfo makes *Server a reflection.ServiceInfoProvider.
func (s *Server) GetServiceInfo() map[string]grpc.ServiceInfo { return s.grpc.GetServiceInfo() }

// Serve blocks until the server stops. A clean shutdown returns nil.
func (s *Server) Serve(lis net.Listener) error {
	if err := s.grpc.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("broker: serve: %w", err)
	}
	return nil
}

// Shutdown reports NOT_SERVING, drains streams, then runs GracefulStop. If ctx
// expires first it stops hard; clients retry and Ack is idempotent per lease_id.
func (s *Server) Shutdown(ctx context.Context) error {
	s.health.Shutdown() // every registered service becomes NOT_SERVING
	s.service.Drain()

	stopped := make(chan struct{})
	go func() {
		s.grpc.GracefulStop()
		close(stopped)
	}()

	var err error
	select {
	case <-stopped:
	case <-ctx.Done():
		s.grpc.Stop()
		<-stopped
		err = fmt.Errorf("broker: shutdown: %w", ctx.Err())
	}
	// Don't close the pool under a confirmation still being cancelled.
	waitCtx, cancel := context.WithTimeout(context.Background(), batchTimeout)
	defer cancel()
	if werr := s.service.waitConfirmations(waitCtx); werr != nil && err == nil {
		err = fmt.Errorf("broker: shutdown: a confirmation statement is still running: %w", werr)
	}
	return err
}

// drainServerStream gives an auxiliary handler a cancellable context.
type drainServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *drainServerStream) Context() context.Context { return s.ctx }

// drainStreams ends health Watch and reflection streams on drain; GracefulStop
// would wait on them forever. The handler runs in its own goroutine, abandoned
// on drain so gRPC cancels the transport under a blocked Recv/Send.
// hopper.v1 methods pass through: LeaseJobs drains itself.
func (s *Service) drainStreams(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if strings.HasPrefix(info.FullMethod, "/"+hopperv1.HopperService_ServiceDesc.ServiceName+"/") {
		return handler(srv, stream)
	}
	draining := status.Error(codes.Unavailable, "broker is shutting down")

	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	select {
	case <-s.shutdown:
		return draining
	default:
	}

	done := make(chan error, 1)
	s.auxActive.Add(1)
	go func() {
		defer s.auxActive.Add(-1)
		done <- handler(srv, &drainServerStream{ServerStream: stream, ctx: ctx})
	}()
	select {
	case err := <-done:
		return err
	case <-s.shutdown:
		return draining
	case <-ctx.Done():
		return toStatus(ctx.Err())
	}
}
