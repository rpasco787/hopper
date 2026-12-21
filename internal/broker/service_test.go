package broker

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
)

// newTestClient serves svc on a real grpc.Server over bufconn and returns a
// client. opts are extra server options.
func newTestClient(t *testing.T, svc *Service, opts ...grpc.ServerOption) hopperv1.HopperServiceClient {
	t.Helper()

	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer(append([]grpc.ServerOption{
		grpc.MaxRecvMsgSize(MaxMessageBytes),
		grpc.MaxSendMsgSize(MaxMessageBytes),
	}, opts...)...)
	hopperv1.RegisterHopperServiceServer(srv, svc)

	go func() {
		if err := srv.Serve(lis); err != nil {
			t.Logf("test server stopped: %v", err)
		}
	}()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)

	t.Cleanup(func() {
		conn.Close()
		// Drain first, so lease streams end the real way rather than severed.
		svc.Drain()
		srv.Stop()
		lis.Close()
	})
	return hopperv1.NewHopperServiceClient(conn)
}

func newTestService(t *testing.T, st *fakeStore) (hopperv1.HopperServiceClient, *Service) {
	t.Helper()
	svc := NewService(st, Config{PollInterval: 5 * time.Millisecond})
	return newTestClient(t, svc), svc
}

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}
