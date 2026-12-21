//go:build evidence

package accounting

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestEvidence re-judges a scenario's saved evidence offline from
// HOPPER_EVIDENCE; damage a copy to show a check can fail
// (docs/design/conformance.md).
func TestEvidence(t *testing.T) {
	dir := os.Getenv("HOPPER_EVIDENCE")
	if dir == "" {
		t.Skip("set HOPPER_EVIDENCE to a scenario's evidence directory")
	}
	e, ev, err := ReadEvidence(dir)
	require.NoError(t, err)
	p := Judge(e, ev)
	for _, s := range p {
		t.Log(s)
	}
	require.Empty(t, p, "%s: %s", e.Scenario, dir)
}
