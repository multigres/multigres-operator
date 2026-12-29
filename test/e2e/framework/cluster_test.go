//go:build e2e

package framework

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOperatorImage(t *testing.T) {
	t.Setenv("OPERATOR_IMG", "")
	require.Equal(t, "ghcr.io/multigres/multigres-operator:dev", OperatorImage())

	t.Setenv("OPERATOR_IMG", "example.test/operator:v1.2.3")
	require.Equal(t, "example.test/operator:v1.2.3", OperatorImage())
}

func TestShouldKeepCluster(t *testing.T) {
	for _, tt := range []struct {
		policy    string
		onSuccess bool
		onFailure bool
	}{
		{"", false, false},
		{"never", false, false},
		{"on-failure", false, true},
		{"always", true, true},
	} {
		t.Run(tt.policy, func(t *testing.T) {
			t.Setenv("E2E_KEEP_CLUSTERS", tt.policy)
			require.Equal(t, tt.onSuccess, ShouldKeepCluster(false))
			require.Equal(t, tt.onFailure, ShouldKeepCluster(true))
		})
	}
}
