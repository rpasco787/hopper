package broker

import (
	"math/rand/v2"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

// Keepalive. SDKs ping every 10s; this floor must stay below that or gRPC
// answers GOAWAY "too_many_pings".
const (
	minClientPingInterval = 5 * time.Second
	// Pinging silent clients closes a vanished worker's lease stream in ~40s.
	serverPingInterval = 30 * time.Second
	serverPingTimeout  = 10 * time.Second
)

// lifetimeOptions bound connection lifetime and dead-peer detection.
func lifetimeOptions(cfg Config) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             minClientPingInterval,
			PermitWithoutStream: true,
		}),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    serverPingInterval,
			Timeout: serverPingTimeout,
			// Zero is "never". Grace stays unlimited: expiry would cut live
			// streams and strand leased-but-unsent rows.
			MaxConnectionAge: cfg.MaxConnectionAge,
		}),
	}
}

// jitter spreads d by ±10% so streams opened together don't age out together.
func jitter(d time.Duration) time.Duration {
	return d + time.Duration((rand.Float64()*0.2-0.1)*float64(d))
}
