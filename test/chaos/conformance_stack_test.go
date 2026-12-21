//go:build conformance

package chaos

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestTheChaosSuiteStillRunsTheGoWorkerFromTheTree: with no worker image named,
// the stack builds and runs the Go worker from the tree.
func TestTheChaosSuiteStillRunsTheGoWorkerFromTheTree(t *testing.T) {
	require.Equal(t, []string{"-f", "../../docker-compose.yml", "-f", "compose.yaml"}, stackFiles("", 1))
	require.Equal(t, []string{"broker", "broker-standby", "worker"}, buildServices(""))
}

// TestANamedWorkerImageIsRunNotBuilt: a named image is the unbuilt worker
// service; the Go worker becomes worker-go.
func TestANamedWorkerImageIsRunNotBuilt(t *testing.T) {
	const image = "hopper-example-worker:dev"
	require.Equal(t, []string{"-f", "../../docker-compose.yml", "-f", "compose.yaml", "-f", "worker-image.yaml"}, stackFiles(image, 1))
	require.Equal(t, []string{"broker", "broker-standby", "worker-go"}, buildServices(image))
	require.NotContains(t, buildServices(image), "worker")
}

// TestTwoShardsMergeShardsYamlLast: shards.yaml is merged last.
func TestTwoShardsMergeShardsYamlLast(t *testing.T) {
	require.Equal(t, []string{"-f", "../../docker-compose.yml", "-f", "compose.yaml", "-f", "shards.yaml"}, stackFiles("", 2))
	require.Equal(t, []string{"-f", "../../docker-compose.yml", "-f", "compose.yaml", "-f", "worker-image.yaml", "-f", "shards.yaml"},
		stackFiles("hopper-example-worker:dev", 2))
}
